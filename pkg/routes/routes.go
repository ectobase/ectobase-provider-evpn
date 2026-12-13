// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package routes is the fabric's EVPN routes: what the backend originates
// for its attachments (type-2 MAC/IP, type-3 IMET), their GoBGP paths, and
// the parse of a received path, which the agent programs.
//
// A route's distinguisher is <node>:<vni> (type 1: the VTEP's IPv4 address
// and the VNI as its 16-bit number), its route target <asn>:<vni>
// (RouteTarget: two-octet AS specific up to AS 65535, four-octet above),
// its next hop the node. A type-2 route carries the attachment's epoch as
// the sequence number of a MAC Mobility extended community (RFC 7432 §15) and
// its preference as LOCAL_PREF: PrefActive, or PrefTarget for a migration
// target that is not promoted yet.
package routes

import (
	"cmp"
	"fmt"
	"math"
	"net/netip"
	"slices"

	"github.com/osrg/gobgp/v4/pkg/apiutil"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"

	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

const (
	// PrefActive is the LOCAL_PREF of an active attachment's route.
	PrefActive = 100
	// PrefTarget is the LOCAL_PREF of a migration target's route until it
	// is promoted: hosts keep sending to the source.
	PrefTarget = 50
)

// Kind is an EVPN route type.
type Kind int

const (
	// MACIP is a type-2 MAC/IP advertisement route.
	MACIP Kind = 2
	// IMET is a type-3 inclusive multicast Ethernet tag route.
	IMET Kind = 3
)

// Route is one EVPN route.
type Route struct {
	Kind Kind
	VNI  uint32
	// Node is the VTEP's IPv4 address: the next hop, and the
	// distinguisher's administrator.
	Node string
	// MAC (canonical, lower case) and IP (may be empty) of a MACIP route.
	MAC string
	IP  string
	// LocalPref and Epoch (the MAC Mobility sequence number) of a MACIP
	// route.
	LocalPref uint32
	Epoch     uint32
}

// Key is the route's NLRI identity: two routes with one key replace each
// other in a speaker.
func (r Route) Key() string {
	if r.Kind == IMET {
		return fmt.Sprintf("imet/%s/%d", r.Node, r.VNI)
	}
	return fmt.Sprintf("macip/%s/%d/%s/%s", r.Node, r.VNI, r.MAC, r.IP)
}

// Validate checks that r can be originated.
func (r Route) Validate() error {
	if r.VNI < 1 || r.VNI > evpncontext.MaxVNI {
		return fmt.Errorf("route %s: vni %d is not in 1..%d", r.Key(), r.VNI, evpncontext.MaxVNI)
	}
	if a, err := netip.ParseAddr(r.Node); err != nil || !a.Is4() {
		return fmt.Errorf("route %s: node %q is not an IPv4 address", r.Key(), r.Node)
	}
	switch r.Kind {
	case IMET:
		return nil
	case MACIP:
		if mac, err := evpncontext.ParseMAC(r.MAC); err != nil {
			return fmt.Errorf("route %s: %w", r.Key(), err)
		} else if mac != r.MAC {
			return fmt.Errorf("route %s: mac %q is not canonical (%s)", r.Key(), r.MAC, mac)
		}
		if r.LocalPref != PrefActive && r.LocalPref != PrefTarget {
			return fmt.Errorf("route %s: local preference %d is neither %d nor %d", r.Key(), r.LocalPref, PrefActive, PrefTarget)
		}
		if r.IP != "" {
			if a, err := netip.ParseAddr(r.IP); err != nil || !a.Is4() {
				return fmt.Errorf("route %s: ip %q is not an IPv4 address", r.Key(), r.IP)
			}
		}
		return nil
	default:
		return fmt.Errorf("route %s: unknown kind %d", r.Key(), r.Kind)
	}
}

// Path returns r as a GoBGP path of the fabric whose AS is asn.
func (r Route) Path(asn uint32) (*apiutil.Path, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	if asn == 0 {
		return nil, fmt.Errorf("route %s: AS 0", r.Key())
	}
	node := netip.MustParseAddr(r.Node)
	rd, err := bgp.NewRouteDistinguisherIPAddressAS(node, uint16(r.VNI))
	if err != nil {
		return nil, err
	}
	comms := []bgp.ExtendedCommunityInterface{
		RouteTarget(asn, r.VNI),
		bgp.NewEncapExtended(bgp.TUNNEL_TYPE_VXLAN),
	}
	var nlri *bgp.EVPNNLRI
	attrs := []bgp.PathAttributeInterface{bgp.NewPathAttributeOrigin(bgp.BGP_ORIGIN_ATTR_TYPE_IGP)}
	switch r.Kind {
	case MACIP:
		var ip netip.Addr
		if r.IP != "" {
			ip = netip.MustParseAddr(r.IP)
		}
		if nlri, err = bgp.NewEVPNMacIPAdvertisementRoute(rd, bgp.EthernetSegmentIdentifier{}, 0, r.MAC, ip, []uint32{r.VNI}); err != nil {
			return nil, err
		}
		comms = append(comms, bgp.NewMacMobilityExtended(r.Epoch, false))
		attrs = append(attrs, bgp.NewPathAttributeLocalPref(r.LocalPref))
	case IMET:
		if nlri, err = bgp.NewEVPNMulticastEthernetTagRoute(rd, 0, node); err != nil {
			return nil, err
		}
		tunnel, err := bgp.NewIngressReplTunnelID(node)
		if err != nil {
			return nil, err
		}
		attrs = append(attrs, bgp.NewPathAttributeLocalPref(PrefActive),
			bgp.NewPathAttributePmsiTunnel(bgp.PMSI_TUNNEL_TYPE_INGRESS_REPL, false, r.VNI, tunnel))
	}
	reach, err := bgp.NewPathAttributeMpReachNLRI(bgp.RF_EVPN, []bgp.PathNLRI{{NLRI: nlri}}, node)
	if err != nil {
		return nil, err
	}
	attrs = append(attrs, reach, bgp.NewPathAttributeExtendedCommunities(comms))
	return &apiutil.Path{Family: bgp.RF_EVPN, Nlri: nlri, Attrs: attrs}, nil
}

// Parse returns the route a received path carries, and false for a path
// that is not the fabric's: no route target of asn, not type 2 or 3, or a
// withdrawal, nor a route Validate refuses (an IPv6 or no next hop, a
// multicast MAC, a VNI out of range, a foreign LOCAL_PREF). GoBGP v4 hands
// paths over decoded (apiutil.Path).
func Parse(p *apiutil.Path, asn uint32) (Route, bool) {
	if p == nil || p.Withdrawal {
		return Route{}, false
	}
	evpn, ok := p.Nlri.(*bgp.EVPNNLRI)
	if !ok {
		return Route{}, false
	}
	var r Route
	var rt bool
	r.LocalPref = PrefActive
	for _, a := range p.Attrs {
		switch a := a.(type) {
		case *bgp.PathAttributeMpReachNLRI:
			r.Node = a.Nexthop.String()
		case *bgp.PathAttributeNextHop:
			r.Node = a.Value.String()
		case *bgp.PathAttributeLocalPref:
			r.LocalPref = a.Value
		case *bgp.PathAttributeExtendedCommunities:
			for _, c := range a.Value {
				switch c := c.(type) {
				case *bgp.TwoOctetAsSpecificExtended:
					if asn <= math.MaxUint16 && c.SubType == bgp.EC_SUBTYPE_ROUTE_TARGET && uint32(c.AS) == asn {
						r.VNI, rt = c.LocalAdmin, true
					}
				case *bgp.FourOctetAsSpecificExtended:
					if asn > math.MaxUint16 && c.SubType == bgp.EC_SUBTYPE_ROUTE_TARGET && c.AS == asn {
						r.VNI, rt = uint32(c.LocalAdmin), true
					}
				case *bgp.MacMobilityExtended:
					r.Epoch = c.Sequence
				}
			}
		}
	}
	if !rt {
		return Route{}, false
	}
	switch d := evpn.RouteTypeData.(type) {
	case *bgp.EVPNMacIPAdvertisementRoute:
		r.Kind, r.MAC = MACIP, d.MacAddress.String()
		if d.IPAddress.IsValid() && !d.IPAddress.IsUnspecified() {
			r.IP = d.IPAddress.String()
		}
	case *bgp.EVPNMulticastEthernetTagRoute:
		r.Kind, r.LocalPref, r.Epoch = IMET, 0, 0
	default:
		return Route{}, false
	}
	return r, r.Validate() == nil
}

// Better reports whether a is preferred over b for the same MAC: the higher
// LOCAL_PREF, then the higher epoch, then the lower node (deterministic).
func Better(a, b Route) bool {
	if c := cmp.Compare(a.LocalPref, b.LocalPref); c != 0 {
		return c > 0
	}
	if c := cmp.Compare(a.Epoch, b.Epoch); c != 0 {
		return c > 0
	}
	return a.Node < b.Node
}

// Sorted returns routes in the order a speaker adds them: by epoch, so no
// MAC/IP route is added below a sequence number already there (GoBGP
// refuses that), then by key.
func Sorted(rs []Route) []Route {
	out := slices.Clone(rs)
	slices.SortFunc(out, func(a, b Route) int {
		if c := cmp.Compare(a.Epoch, b.Epoch); c != 0 {
			return c
		}
		return cmp.Compare(a.Key(), b.Key())
	})
	return out
}

// RouteTarget is the fabric's route target of a VNI, <asn>:<vni>: two-octet
// AS specific for an AS up to 65535, four-octet AS specific above (its
// 16-bit local administrator holds any VNI, Validate keeps them ≤ 65535).
func RouteTarget(asn, vni uint32) bgp.ExtendedCommunityInterface {
	if asn > math.MaxUint16 {
		return bgp.NewFourOctetAsSpecificExtended(bgp.EC_SUBTYPE_ROUTE_TARGET, asn, uint16(vni), true)
	}
	return bgp.NewTwoOctetAsSpecificExtended(bgp.EC_SUBTYPE_ROUTE_TARGET, uint16(asn), vni, true)
}
