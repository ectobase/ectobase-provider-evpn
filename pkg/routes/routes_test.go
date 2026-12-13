// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package routes

import (
	"reflect"
	"testing"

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
	tr.Unfence("s")
	a2 := atts["a2"]
	a2.Suppressed = true
	atts["a2"] = a2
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
