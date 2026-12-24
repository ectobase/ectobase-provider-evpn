// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package dataplane is the agent's kernel dataplane: per VNI a bridge
// br-<vni> and a VXLAN device vx-<vni> (learning, the local VTEP,
// dstport 4789; the bridge port locked, its learning and unknown-unicast
// flooding off, neigh_suppress on), per attachment a tap enslaved to the
// bridge that passes only its guest's own frames, and the forwarding state the
// fabric's routes call for: the FDB of the VXLAN device, the bridge's
// static entries and its neighbour entries. None of the devices takes part
// in the host's IP stack.
package dataplane

import (
	"maps"
	"net/netip"
	"slices"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// FDB is one VNI's forwarding state.
type FDB struct {
	// Flood are the remote VTEPs that get broadcast and multicast frames:
	// an all-zero FDB entry appended for each. Unknown unicast is not
	// flooded into the fabric.
	Flood []string
	// Unicast is where each remote MAC lives: an FDB entry of the VXLAN
	// device with dst.
	Unicast map[string]string
	// Ports is the bridge port of each MAC's static, sticky bridge entry:
	// the VXLAN device for Unicast's MACs, its tap for a local attachment
	// that holds its MAC here. Bridge learning is off on every port, so
	// these are all the bridge knows, and no guest frame moves them.
	Ports map[string]string
	// Neigh are the bridge's neighbour entries (IP to MAC), from which it
	// answers ARP for remote addresses (neigh_suppress).
	Neigh map[string]string
	// Checked: the VXLAN device takes a frame only from the VTEP that Unicast
	// has for its source MAC (checkSources): a MAC without a route, or its
	// copy at another VTEP than the route's, reaches no guest here.
	Checked bool
}

// Equal reports whether f and g are the same state.
func (f FDB) Equal(g FDB) bool {
	return slices.Equal(f.Flood, g.Flood) && maps.Equal(f.Unicast, g.Unicast) && maps.Equal(f.Ports, g.Ports) && maps.Equal(f.Neigh, g.Neigh) && f.Checked == g.Checked
}

// Local is an attachment plumbed on this host.
type Local struct {
	MAC string
	// Tap is its tap: the bridge port of its MAC while it holds the MAC
	// here.
	Tap string
	// Active: not a migration target waiting for its promotion.
	Active bool
	// Epoch is its grant's.
	Epoch uint32
}

// route is l as a route of this host would be: what a remote route of its
// MAC is compared with.
func (l Local) route(self netip.Addr, vni uint32) routes.Route {
	pref := uint32(routes.PrefTarget)
	if l.Active {
		pref = routes.PrefActive
	}
	return routes.Route{Kind: routes.MACIP, VNI: vni, Node: self.String(), MAC: l.MAC, LocalPref: pref, Epoch: l.Epoch}
}

// Desired returns, for each local VNI, the forwarding state the routes
// call for on the host whose VTEP is self:
//   - Flood: the nodes of the VNI's IMET routes, other than self;
//   - Unicast: for each MAC, the node of its best route (routes.Better)
//     among those of other nodes, unless a local attachment of the MAC is
//     at least as good (Local.route: an active one at PrefActive, a target
//     at PrefTarget, at its epoch). So a migration target's host sends to
//     the source until the target is promoted, and the source's host sends
//     to the target once the target's route is promoted, although the
//     source's attachment stays until its Detach;
//   - Ports: the VXLAN device for each of those MACs, the tap of the best
//     local attachment for every other local MAC;
//   - Neigh: the IP to MAC entry of each such route that has an IP; two
//     MACs of one IP: the better route's.
//   - Checked: always. So who may send into a VNI is who has a route in it.
func Desired(self netip.Addr, locals map[uint32][]Local, rs []routes.Route) map[uint32]FDB {
	out := make(map[uint32]FDB, len(locals))
	local := map[uint32]map[string]Local{}
	for vni, ls := range locals {
		out[vni] = FDB{Unicast: map[string]string{}, Ports: map[string]string{}, Neigh: map[string]string{}, Checked: true}
		local[vni] = map[string]Local{}
		for _, l := range ls {
			if old, ok := local[vni][l.MAC]; !ok || routes.Better(l.route(self, vni), old.route(self, vni)) {
				local[vni][l.MAC] = l
			}
		}
	}
	best := map[uint32]map[string]routes.Route{}
	for _, r := range rs {
		f, ok := out[r.VNI]
		if !ok || r.Node == self.String() {
			continue
		}
		switch r.Kind {
		case routes.IMET:
			if !slices.Contains(f.Flood, r.Node) {
				f.Flood = append(f.Flood, r.Node)
				out[r.VNI] = f
			}
		case routes.MACIP:
			if best[r.VNI] == nil {
				best[r.VNI] = map[string]routes.Route{}
			}
			if old, ok := best[r.VNI][r.MAC]; !ok || routes.Better(r, old) {
				best[r.VNI][r.MAC] = r
			}
		}
	}
	for vni, f := range out {
		slices.Sort(f.Flood)
		byIP := map[string]routes.Route{}
		for m, r := range best[vni] {
			if l, ok := local[vni][m]; ok && !routes.Better(r, l.route(self, vni)) {
				continue
			}
			f.Unicast[m] = r.Node
			f.Ports[m] = VXLANName(vni)
			if old, ok := byIP[r.IP]; r.IP != "" && (!ok || routes.Better(r, old)) {
				byIP[r.IP] = r
			}
		}
		for ip, r := range byIP {
			f.Neigh[ip] = r.MAC
		}
		for m, l := range local[vni] {
			if _, remote := f.Unicast[m]; !remote && l.Tap != "" {
				f.Ports[m] = l.Tap
			}
		}
		out[vni] = f
	}
	return out
}
