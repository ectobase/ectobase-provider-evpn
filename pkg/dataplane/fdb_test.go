// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"net/netip"
	"reflect"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

var self = netip.MustParseAddr("192.0.2.1")

func mac(node, m, ip string, pref, epoch uint32) routes.Route {
	return routes.Route{Kind: routes.MACIP, VNI: 7, Node: node, MAC: m, IP: ip, LocalPref: pref, Epoch: epoch}
}

func imet(vni uint32, node string) routes.Route {
	return routes.Route{Kind: routes.IMET, VNI: vni, Node: node}
}

func TestDesired(t *testing.T) {
	const m1, m2, m3 = "02:ec:00:00:00:01", "02:ec:00:00:00:02", "02:ec:00:00:00:03"
	locals := map[uint32][]Local{7: {{MAC: m1, Tap: "ectoa", Active: true, Epoch: 1}}}
	rs := []routes.Route{
		imet(7, "192.0.2.1"), imet(7, "192.0.2.3"), imet(7, "192.0.2.2"), imet(8, "192.0.2.2"),
		mac("192.0.2.1", m1, "10.0.0.2", routes.PrefActive, 1), // our own: never an entry
		mac("192.0.2.2", m1, "10.0.0.2", routes.PrefTarget, 2), // a target of our active MAC: local wins
		mac("192.0.2.2", m2, "10.0.0.3", routes.PrefActive, 1),
		mac("192.0.2.3", m2, "10.0.0.3", routes.PrefTarget, 2), // lower preference loses
		mac("192.0.2.3", m3, "", routes.PrefActive, 4),
		mac("192.0.2.2", m3, "", routes.PrefActive, 3),                                                   // lower epoch loses
		{Kind: routes.MACIP, VNI: 8, Node: "192.0.2.2", MAC: m3, LocalPref: routes.PrefActive, Epoch: 1}, // VNI 8 is not local
	}
	got := Desired(self, locals, rs)
	want := map[uint32]FDB{7: {
		Flood:   []string{"192.0.2.2", "192.0.2.3"},
		Unicast: map[string]string{m2: "192.0.2.2", m3: "192.0.2.3"},
		Ports:   map[string]string{m1: "ectoa", m2: "vx-7", m3: "vx-7"},
		Neigh:   map[string]string{"10.0.0.3": m2},
		Checked: true,
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Desired =\n %+v\nwant\n %+v", got, want)
	}
}

// TestDesiredFollowsAMigration: while the local attachment is a target the
// source's route wins; once it is active, the MAC has no fabric entry and
// its static entry is on its tap.
func TestDesiredFollowsAMigration(t *testing.T) {
	const m = "02:ec:00:00:00:01"
	rs := []routes.Route{mac("192.0.2.2", m, "10.0.0.2", routes.PrefActive, 1), mac("192.0.2.1", m, "10.0.0.2", routes.PrefTarget, 2)}
	target := Desired(self, map[uint32][]Local{7: {{MAC: m, Tap: "ectot", Active: false, Epoch: 2}}}, rs)
	if target[7].Unicast[m] != "192.0.2.2" || target[7].Ports[m] != "vx-7" {
		t.Fatalf("a local target: %+v, want the source's node", target[7])
	}
	promoted := Desired(self, map[uint32][]Local{7: {{MAC: m, Tap: "ectot", Active: true, Epoch: 2}}}, rs)
	if _, ok := promoted[7].Unicast[m]; ok || promoted[7].Ports[m] != "ectot" {
		t.Fatalf("a promoted local MAC still has a fabric entry: %+v", promoted[7])
	}
}

// TestDesiredOnTheMigrationSource: the source host keeps its attachment,
// active at the old epoch, until its Detach. Once the target's route is
// promoted (a higher epoch at the same preference) it wins: the source
// host's guests send to the target's VTEP, and the MAC's static entry moves
// from the source's tap to the VXLAN port. Before, the target's route (a
// lower preference) loses to the local holder.
func TestDesiredOnTheMigrationSource(t *testing.T) {
	const m = "02:ec:00:00:00:01"
	src := map[uint32][]Local{7: {{MAC: m, Tap: "ectos", Active: true, Epoch: 1}}}
	before := Desired(self, src, []routes.Route{mac("192.0.2.2", m, "10.0.0.2", routes.PrefTarget, 2)})
	if _, ok := before[7].Unicast[m]; ok || before[7].Ports[m] != "ectos" {
		t.Fatalf("before the promotion: %+v, want the MAC on the local tap", before[7])
	}
	after := Desired(self, src, []routes.Route{mac("192.0.2.2", m, "10.0.0.2", routes.PrefActive, 2)})
	want := FDB{Unicast: map[string]string{m: "192.0.2.2"}, Ports: map[string]string{m: "vx-7"}, Neigh: map[string]string{"10.0.0.2": m}, Checked: true}
	if !after[7].Equal(want) {
		t.Fatalf("after the promotion: %+v, want %+v", after[7], want)
	}
	stale := Desired(self, src, []routes.Route{mac("192.0.2.2", m, "10.0.0.2", routes.PrefActive, 1)})
	if _, ok := stale[7].Unicast[m]; ok {
		t.Fatalf("a remote route no better than the local holder won: %+v", stale[7])
	}
}

// TestDesiredNeighIsDeterministic: two MACs claim one IP; the better
// route's MAC answers for it, whatever the order of the routes.
func TestDesiredNeighIsDeterministic(t *testing.T) {
	a := mac("192.0.2.2", "02:ec:00:00:00:02", "10.0.0.9", routes.PrefActive, 3)
	b := mac("192.0.2.3", "02:ec:00:00:00:03", "10.0.0.9", routes.PrefActive, 5)
	locals := map[uint32][]Local{7: nil}
	for range 20 {
		for _, rs := range [][]routes.Route{{a, b}, {b, a}} {
			if got := Desired(self, locals, rs)[7].Neigh["10.0.0.9"]; got != b.MAC {
				t.Fatalf("10.0.0.9 answered by %s, want %s (the higher epoch)", got, b.MAC)
			}
		}
	}
}

func TestFDBEqual(t *testing.T) {
	if !(FDB{}).Equal(FDB{Unicast: map[string]string{}, Ports: map[string]string{}, Neigh: map[string]string{}}) {
		t.Fatal("empty and nil differ")
	}
	if (FDB{Flood: []string{"a"}}).Equal(FDB{}) {
		t.Fatal("a flood entry is no difference")
	}
	if (FDB{Checked: true}).Equal(FDB{}) {
		t.Fatal("an FDB with the source check equals one without")
	}
	if (FDB{Ports: map[string]string{"02:ec:00:00:00:01": "vx-7"}}).Equal(FDB{}) {
		t.Fatal("a static bridge entry is no difference")
	}
}
