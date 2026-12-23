// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package routes

import (
	"net"
	"net/netip"
	"reflect"
	"slices"
	"testing"

	"github.com/osrg/gobgp/v4/pkg/apiutil"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"

	"github.com/ectobase/ectobase/eri/subject"
)

const asn = 65000

func macip(node string, epoch uint32, pref uint32) Route {
	return Route{Kind: MACIP, VNI: 10001, Node: node, MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", LocalPref: pref, Epoch: epoch}
}

// TestPathCarriesTheFabricAttributes checks the wire form of a type-2 and
// a type-3 route: RD node:vni, RT asn:vni, VXLAN encapsulation, next hop,
// LOCAL_PREF, the epoch as the MAC Mobility sequence number, and the PMSI
// tunnel of an IMET route.
func TestPathCarriesTheFabricAttributes(t *testing.T) {
	p, err := macip("192.0.2.1", 7, PrefTarget).Path(asn)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := p.Nlri.String(), "[type:macadv][rd:192.0.2.1:10001][etag:0][mac:02:ec:00:00:00:01][ip:10.10.0.2]"; got != want {
		t.Fatalf("NLRI %s, want %s", got, want)
	}
	var seen []string
	for _, a := range p.Attrs {
		switch a := a.(type) {
		case *bgp.PathAttributeMpReachNLRI:
			seen = append(seen, "nh="+a.Nexthop.String())
		case *bgp.PathAttributeLocalPref:
			seen = append(seen, "lp="+itoa(a.Value))
		case *bgp.PathAttributeExtendedCommunities:
			for _, c := range a.Value {
				seen = append(seen, c.String())
			}
		}
	}
	want := []string{"lp=50", "nh=192.0.2.1", "65000:10001", "VXLAN", "mac-mobility: 7"}
	for _, w := range want {
		if !contains(seen, w) {
			t.Errorf("attributes %v lack %q", seen, w)
		}
	}
	p, err = Route{Kind: IMET, VNI: 10001, Node: "192.0.2.1"}.Path(asn)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := p.Nlri.String(), "[type:multicast][rd:192.0.2.1:10001][etag:0][ip:192.0.2.1]"; got != want {
		t.Fatalf("IMET NLRI %s, want %s", got, want)
	}
	pmsi := false
	for _, a := range p.Attrs {
		if pt, ok := a.(*bgp.PathAttributePmsiTunnel); ok && pt.TunnelType == bgp.PMSI_TUNNEL_TYPE_INGRESS_REPL && pt.Label == 10001 {
			pmsi = true
		}
	}
	if !pmsi {
		t.Fatal("the IMET route has no ingress-replication PMSI tunnel with the VNI")
	}
}

func itoa(v uint32) string { return string(appendUint(nil, v)) }
func appendUint(b []byte, v uint32) []byte {
	if v >= 10 {
		b = appendUint(b, v/10)
	}
	return append(b, byte('0'+v%10))
}
func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

func TestParseRoundTrip(t *testing.T) {
	for _, r := range []Route{
		macip("192.0.2.1", 3, PrefActive),
		{Kind: MACIP, VNI: 7, Node: "192.0.2.9", MAC: "02:ec:00:00:00:02", LocalPref: PrefTarget, Epoch: 9},
		{Kind: IMET, VNI: 7, Node: "192.0.2.9"},
	} {
		p, err := r.Path(asn)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := Parse(p, asn)
		if !ok || !reflect.DeepEqual(got, r) {
			t.Fatalf("Parse(Path(%+v)) = %+v, %v", r, got, ok)
		}
		if _, ok := Parse(p, asn+1); ok {
			t.Fatalf("a path with another AS's route target parsed as the fabric's: %+v", r)
		}
		p.Withdrawal = true
		if _, ok := Parse(p, asn); ok {
			t.Fatal("a withdrawal parsed as a route")
		}
	}
}

// TestParseRefusesMalformed: Parse takes only what Validate takes; a path
// of the fabric's AS that would fail it is not a route.
func TestParseRefusesMalformed(t *testing.T) {
	if _, ok := Parse(nil, asn); ok {
		t.Fatal("a nil path parsed")
	}
	setNLRIMAC := func(mac net.HardwareAddr) func(*apiutil.Path) {
		return func(p *apiutil.Path) {
			p.Nlri.(*bgp.EVPNNLRI).RouteTypeData.(*bgp.EVPNMacIPAdvertisementRoute).MacAddress = mac
		}
	}
	setAttrs := func(f func(bgp.PathAttributeInterface) bgp.PathAttributeInterface) func(*apiutil.Path) {
		return func(p *apiutil.Path) {
			var out []bgp.PathAttributeInterface
			for _, a := range p.Attrs {
				if a = f(a); a != nil {
					out = append(out, a)
				}
			}
			p.Attrs = out
		}
	}
	nextHop := func(nh string) func(*apiutil.Path) {
		return setAttrs(func(a bgp.PathAttributeInterface) bgp.PathAttributeInterface {
			mp, ok := a.(*bgp.PathAttributeMpReachNLRI)
			if !ok {
				return a
			}
			if nh == "" {
				return nil
			}
			out, err := bgp.NewPathAttributeMpReachNLRI(bgp.RF_EVPN, mp.Value, netip.MustParseAddr(nh))
			if err != nil {
				t.Fatal(err)
			}
			return out
		})
	}
	rtVNI := func(vni uint32) func(*apiutil.Path) {
		return setAttrs(func(a bgp.PathAttributeInterface) bgp.PathAttributeInterface {
			ec, ok := a.(*bgp.PathAttributeExtendedCommunities)
			if !ok {
				return a
			}
			vals := slices.Clone(ec.Value)
			vals[0] = bgp.NewTwoOctetAsSpecificExtended(bgp.EC_SUBTYPE_ROUTE_TARGET, asn, vni, true)
			return bgp.NewPathAttributeExtendedCommunities(vals)
		})
	}
	localPref := func(lp uint32) func(*apiutil.Path) {
		return setAttrs(func(a bgp.PathAttributeInterface) bgp.PathAttributeInterface {
			if _, ok := a.(*bgp.PathAttributeLocalPref); ok {
				return bgp.NewPathAttributeLocalPref(lp)
			}
			return a
		})
	}
	for name, tc := range map[string]struct {
		r   Route
		bad func(*apiutil.Path)
	}{
		"ipv6 next hop":        {macip("192.0.2.1", 1, PrefActive), nextHop("fd00::1")},
		"no next hop":          {macip("192.0.2.1", 1, PrefActive), nextHop("")},
		"imet ipv6 next hop":   {Route{Kind: IMET, VNI: 7, Node: "192.0.2.1"}, nextHop("fd00::1")},
		"empty mac":            {macip("192.0.2.1", 1, PrefActive), setNLRIMAC(nil)},
		"multicast mac":        {macip("192.0.2.1", 1, PrefActive), setNLRIMAC(net.HardwareAddr{0x01, 0, 0x5e, 0, 0, 1})},
		"vni 0":                {macip("192.0.2.1", 1, PrefActive), rtVNI(0)},
		"vni above 65535":      {macip("192.0.2.1", 1, PrefActive), rtVNI(70000)},
		"imet vni above 65535": {Route{Kind: IMET, VNI: 7, Node: "192.0.2.1"}, rtVNI(70000)},
		"foreign local pref":   {macip("192.0.2.1", 1, PrefActive), localPref(200)},
	} {
		p, err := tc.r.Path(asn)
		if err != nil {
			t.Fatal(err)
		}
		tc.bad(p)
		if got, ok := Parse(p, asn); ok {
			t.Errorf("%s: parsed as %+v", name, got)
		}
	}
}

// TestValidateTakesCanonicalMACs: a MAC/IP route's MAC is lower case with
// colons, the form Parse returns, so Key matches across the wire.
func TestValidateTakesCanonicalMACs(t *testing.T) {
	for _, mac := range []string{"02:EC:00:00:00:01", "02-ec-00-00-00-01", "02ec.0000.0001"} {
		r := macip("192.0.2.1", 1, PrefActive)
		r.MAC = mac
		if err := r.Validate(); err == nil {
			t.Errorf("MAC %q accepted", mac)
		}
	}
}

// wire serializes p as an UPDATE message and parses it back, as a peer
// receives it.
func wire(t *testing.T, p *apiutil.Path) *apiutil.Path {
	t.Helper()
	b, err := bgp.NewBGPUpdateMessage(nil, p.Attrs, nil).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	m, err := bgp.ParseBGPMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	u := m.Body.(*bgp.BGPUpdate)
	for _, a := range u.PathAttributes {
		if mp, ok := a.(*bgp.PathAttributeMpReachNLRI); ok && len(mp.Value) == 1 {
			return &apiutil.Path{Family: bgp.RF_EVPN, Nlri: mp.Value[0].NLRI, Attrs: u.PathAttributes}
		}
	}
	t.Fatalf("UPDATE %+v has no MP_REACH_NLRI with one NLRI", u)
	return nil
}

// TestWireRoundTrip: a MAC/IP route with and without an IP and an IMET
// route, with a two-octet and a four-octet AS, survive the wire.
func TestWireRoundTrip(t *testing.T) {
	for _, as := range []uint32{asn, 4200000001} {
		for _, r := range []Route{
			macip("192.0.2.1", 3, PrefActive),
			{Kind: MACIP, VNI: 7, Node: "192.0.2.9", MAC: "02:ec:00:00:00:02", LocalPref: PrefTarget, Epoch: 9},
			{Kind: IMET, VNI: 65535, Node: "192.0.2.9"},
		} {
			p, err := r.Path(as)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := Parse(wire(t, p), as)
			if !ok || !reflect.DeepEqual(got, r) {
				t.Fatalf("AS %d: Parse(wire(Path(%+v))) = %+v, %v", as, r, got, ok)
			}
			if _, ok := Parse(wire(t, p), as+1); ok {
				t.Fatalf("AS %d: a route of another AS parsed as the fabric's: %+v", as, r)
			}
		}
	}
}

// TestFourOctetASN: an AS above 65535 makes a four-octet-AS route target
// <asn>:<vni>, which Parse takes; at or below 65535 it stays two-octet.
func TestFourOctetASN(t *testing.T) {
	const big = 4200000001
	r := macip("192.0.2.1", 3, PrefActive)
	p, err := r.Path(big)
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := routeTarget(p).(*bgp.FourOctetAsSpecificExtended); !ok || c.AS != big || c.LocalAdmin != 10001 || c.SubType != bgp.EC_SUBTYPE_ROUTE_TARGET {
		t.Fatalf("route target %#v, want four-octet %d:10001", routeTarget(p), big)
	}
	if got, ok := Parse(p, big); !ok || !reflect.DeepEqual(got, r) {
		t.Fatalf("Parse(Path(%+v)) with AS %d = %+v, %v", r, big, got, ok)
	}
	if _, ok := Parse(p, big&0xffff); ok {
		t.Fatal("a four-octet AS route target matched its low 16 bits")
	}
	if p, err = r.Path(65535); err != nil {
		t.Fatal(err)
	}
	if _, ok := routeTarget(p).(*bgp.TwoOctetAsSpecificExtended); !ok {
		t.Fatalf("AS 65535: route target %#v, want two-octet", routeTarget(p))
	}
	if _, err := r.Path(0); err == nil {
		t.Fatal("Path with AS 0 succeeded")
	}
}

// routeTarget is p's first extended community, the route target.
func routeTarget(p *apiutil.Path) bgp.ExtendedCommunityInterface {
	for _, a := range p.Attrs {
		if ec, ok := a.(*bgp.PathAttributeExtendedCommunities); ok {
			return ec.Value[0]
		}
	}
	return nil
}

func TestValidate(t *testing.T) {
	for _, r := range []Route{
		{Kind: MACIP, VNI: 0, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01"},
		{Kind: MACIP, VNI: 70000, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01"},
		{Kind: MACIP, VNI: 1, Node: "fd00::1", MAC: "02:ec:00:00:00:01"},
		{Kind: MACIP, VNI: 1, Node: "192.0.2.1", MAC: "x"},
		{Kind: MACIP, VNI: 1, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", IP: "fd00::2"},
		{Kind: 9, VNI: 1, Node: "192.0.2.1"},
	} {
		if _, err := r.Path(asn); err == nil {
			t.Errorf("Path(%+v) succeeded", r)
		}
	}
}

func TestBetterAndSorted(t *testing.T) {
	if !Better(macip("b", 1, PrefActive), macip("a", 2, PrefTarget)) {
		t.Fatal("LOCAL_PREF must win over the epoch")
	}
	if !Better(macip("b", 3, PrefActive), macip("a", 2, PrefActive)) {
		t.Fatal("at equal LOCAL_PREF the higher epoch must win")
	}
	if !Better(macip("a", 3, PrefActive), macip("b", 3, PrefActive)) {
		t.Fatal("ties must break on the node")
	}
	got := Sorted([]Route{macip("x", 5, 1), {Kind: IMET, VNI: 1, Node: "x"}, macip("y", 2, 1)})
	if got[0].Kind != IMET || got[1].Epoch != 2 || got[2].Epoch != 5 {
		t.Fatalf("Sorted = %+v, want ascending epochs (IMET at 0 first)", got)
	}
}

func TestForSubject(t *testing.T) {
	atts := map[string]Attachment{
		"a1": {ID: "a1", Epoch: 1, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", VNI: 10001},
		"a2": {ID: "a2", Epoch: 2, Node: "192.0.2.2", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", VNI: 10001},
	}
	tr := subject.NewTracker(subject.BackendTier)
	state := func() subject.SubjectState {
		st, _ := tr.Snapshot("s")
		return st
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(tr.Acquire("s", "a1", 1, subject.Active))
	if got := ForSubject(state(), atts); len(got) != 1 || got[0].Node != "192.0.2.1" || got[0].LocalPref != PrefActive || got[0].Epoch != 1 {
		t.Fatalf("active only: %+v", got)
	}
	must(tr.Acquire("s", "a2", 2, subject.MigrationTarget))
	got := ForSubject(state(), atts)
	if len(got) != 2 || got[1].Node != "192.0.2.2" || got[1].LocalPref != PrefTarget {
		t.Fatalf("source and target: %+v", got)
	}
	must(tr.Promote("s", 2))
	if got := ForSubject(state(), atts); len(got) != 1 || got[0].Node != "192.0.2.2" || got[0].LocalPref != PrefActive {
		t.Fatalf("after Promote: %+v, want the target alone at PrefActive", got)
	}
	must(tr.Fence("s", 2))
	if got := ForSubject(state(), atts); len(got) != 0 {
		t.Fatalf("fenced up to the active epoch: %+v, want none", got)
	}
	// Suppressed alone, above the watermark.
	must(tr.Acquire("s", "a3", 3, subject.Active))
	atts["a3"] = Attachment{ID: "a3", Epoch: 3, Node: "192.0.2.1", MAC: atts["a2"].MAC, IP: atts["a2"].IP, VNI: atts["a2"].VNI, Suppressed: true}
	if got := ForSubject(state(), atts); len(got) != 0 {
		t.Fatalf("suppressed: %+v, want none", got)
	}
}

func TestFabric(t *testing.T) {
	src, dst := macip("192.0.2.1", 1, PrefActive), macip("192.0.2.2", 2, PrefTarget)
	other := Route{Kind: MACIP, VNI: 10001, Node: "192.0.2.1", MAC: "02:ec:00:00:00:07", IP: "10.10.0.7", LocalPref: PrefActive, Epoch: 1}
	got := Fabric([]Route{src, dst, other})
	keys := map[string]bool{}
	for _, r := range got {
		keys[r.Key()] = true
	}
	for _, k := range []string{src.Key(), dst.Key(), other.Key(), "imet/192.0.2.1/10001", "imet/192.0.2.2/10001"} {
		if !keys[k] {
			t.Errorf("Fabric lacks %s: %v", k, keys)
		}
	}
	if len(got) != 5 {
		t.Fatalf("Fabric = %d routes, want 5", len(got))
	}
	// Two holders with one key: the better wins.
	low, high := macip("192.0.2.1", 1, PrefActive), macip("192.0.2.1", 4, PrefActive)
	got = Fabric([]Route{high, low})
	for _, r := range got {
		if r.Kind == MACIP && r.Epoch != 4 {
			t.Fatalf("Fabric kept epoch %d of a colliding key, want 4", r.Epoch)
		}
	}
}

// TestFabricCollisionIsOrderFree: of two routes with one key the better
// wins, whichever comes first.
func TestFabricCollisionIsOrderFree(t *testing.T) {
	low, high := macip("192.0.2.1", 1, PrefActive), macip("192.0.2.1", 4, PrefActive)
	target := macip("192.0.2.1", 9, PrefTarget)
	for _, in := range [][]Route{{high, low}, {low, high}, {target, high}, {high, target}} {
		var got []Route
		for _, r := range Fabric(in) {
			if r.Kind == MACIP {
				got = append(got, r)
			}
		}
		if len(got) != 1 || got[0] != high {
			t.Fatalf("Fabric(%+v) MAC/IP routes = %+v, want %+v alone", in, got, high)
		}
	}
}

// TestForSubjectSkipsUnencodableEpochs: an epoch outside the MAC Mobility
// sequence number (0..2^32-1) is never originated.
func TestForSubjectSkipsUnencodableEpochs(t *testing.T) {
	for _, epoch := range []int64{-1, 1 << 32} {
		atts := map[string]Attachment{"a": {ID: "a", Epoch: epoch, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", VNI: 10001}}
		st := subject.SubjectState{ActiveID: "a", Active: epoch, FencedUpTo: -2}
		if got := ForSubject(st, atts); len(got) != 0 {
			t.Errorf("epoch %d: %+v, want no route", epoch, got)
		}
	}
}
