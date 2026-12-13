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
	locals := map[uint32][]Local{7: {{MAC: m1, Active: true}}}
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
		Neigh:   map[string]string{"10.0.0.3": m2},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Desired =\n %+v\nwant\n %+v", got, want)
	}
}

// TestDesiredFollowsAMigration: while the local attachment is a target the
// source's route wins; once it is active, the MAC has no entry.
func TestDesiredFollowsAMigration(t *testing.T) {
	const m = "02:ec:00:00:00:01"
	rs := []routes.Route{mac("192.0.2.2", m, "10.0.0.2", routes.PrefActive, 1), mac("192.0.2.1", m, "10.0.0.2", routes.PrefTarget, 2)}
	target := Desired(self, map[uint32][]Local{7: {{MAC: m, Active: false}}}, rs)
	if target[7].Unicast[m] != "192.0.2.2" {
		t.Fatalf("a local target: %+v, want the source's node", target[7])
	}
	promoted := Desired(self, map[uint32][]Local{7: {{MAC: m, Active: true}}}, rs)
	if _, ok := promoted[7].Unicast[m]; ok {
		t.Fatalf("a promoted local MAC still has a fabric entry: %+v", promoted[7])
	}
}

func TestFDBEqual(t *testing.T) {
	if !(FDB{}).Equal(FDB{Unicast: map[string]string{}, Neigh: map[string]string{}}) {
		t.Fatal("empty and nil differ")
	}
	if (FDB{Flood: []string{"a"}}).Equal(FDB{}) {
		t.Fatal("a flood entry is no difference")
	}
}
