// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"maps"
	"slices"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// index is the backend's subjects with what they originate, kept up to
// date as each subject changes, so that a verb costs the same whatever the
// number of subjects:
//   - desired: every route to originate, by key (routes.Fabric of every
//     subject's MAC/IP routes);
//   - by MAC/IP key, the subjects that have a route of it (two subjects'
//     holders on one node with one MAC and IP collide: the better wins);
//   - by (VNI, node), how many MAC/IP routes call for its IMET route;
//   - by (VNI, MAC), the subjects with a route of that MAC.
type index struct {
	subjects map[string]*Subject
	// routes are each subject's MAC/IP routes.
	routes  map[string][]routes.Route
	desired map[string]routes.Route
	macip   map[string]map[string]routes.Route
	imet    map[string]*counted
	macs    map[vniMAC]map[string]int
}

// counted is an IMET route and how many MAC/IP routes call for it.
type counted struct {
	route routes.Route
	n     int
}

type vniMAC struct {
	vni uint32
	mac string
}

func newIndex() *index {
	return &index{
		subjects: map[string]*Subject{}, routes: map[string][]routes.Route{}, desired: map[string]routes.Route{},
		macip: map[string]map[string]routes.Route{}, imet: map[string]*counted{}, macs: map[vniMAC]map[string]int{},
	}
}

func imetOf(r routes.Route) routes.Route {
	return routes.Route{Kind: routes.IMET, VNI: r.VNI, Node: r.Node}
}

// set makes s the subject of key (nil: none) and returns the keys of its routes
// whose desired state may have changed. Another subject's routes never change
// with it, but where both have the same MAC and IP on one node.
func (x *index) set(key string, s *Subject) []string {
	changed := x.unroute(key)
	delete(x.subjects, key)
	if s != nil {
		x.subjects[key] = s
		changed = append(changed, x.route(key)...)
	}
	slices.Sort(changed)
	changed = slices.Compact(changed)
	for _, k := range changed {
		x.recompute(k)
	}
	return changed
}

// unroute removes subject key's routes from the index and returns their
// keys. The desired routes are recomputed by the caller.
func (x *index) unroute(key string) []string {
	var changed []string
	for _, r := range x.routes[key] {
		k := r.Key()
		delete(x.macip[k], key)
		if len(x.macip[k]) == 0 {
			delete(x.macip, k)
		}
		ik := imetOf(r).Key()
		if c := x.imet[ik]; c != nil {
			if c.n--; c.n <= 0 {
				delete(x.imet, ik)
			}
		}
		changed = append(changed, k, ik)
		vm := vniMAC{r.VNI, r.MAC}
		if x.macs[vm][key]--; x.macs[vm][key] <= 0 {
			delete(x.macs[vm], key)
			if len(x.macs[vm]) == 0 {
				delete(x.macs, vm)
			}
		}
	}
	delete(x.routes, key)
	return changed
}

// route adds subject key's routes to the index and returns their keys.
func (x *index) route(key string) []string {
	s := x.subjects[key]
	if s == nil {
		return nil
	}
	rs := s.routes()
	if len(rs) == 0 {
		return nil
	}
	x.routes[key] = rs
	var changed []string
	for _, r := range rs {
		vm := vniMAC{r.VNI, r.MAC}
		if x.macs[vm] == nil {
			x.macs[vm] = map[string]int{}
		}
		x.macs[vm][key]++
		k := r.Key()
		if x.macip[k] == nil {
			x.macip[k] = map[string]routes.Route{}
		}
		x.macip[k][key] = r
		ik := imetOf(r).Key()
		if x.imet[ik] == nil {
			x.imet[ik] = &counted{route: imetOf(r)}
		}
		x.imet[ik].n++
		changed = append(changed, k, ik)
	}
	return changed
}

// recompute sets the desired route of key from the index.
func (x *index) recompute(key string) {
	if c, ok := x.imet[key]; ok {
		x.desired[key] = c.route
		return
	}
	by, ok := x.macip[key]
	if !ok {
		delete(x.desired, key)
		return
	}
	var best routes.Route
	found := false
	// Sorted, so that equal routes of two subjects pick one.
	for _, sk := range slices.Sorted(maps.Keys(by)) {
		if r := by[sk]; !found || routes.Better(r, best) {
			best, found = r, true
		}
	}
	x.desired[key] = best
}

// user returns a subject other than key with a route of mac on vni,
// "" if none.
func (x *index) user(key string, vni uint32, mac string) string {
	for _, k := range slices.Sorted(maps.Keys(x.macs[vniMAC{vni, mac}])) {
		if k != key {
			return k
		}
	}
	return ""
}

// keysOf returns the keys of every route the attachments of ss may have:
// their MAC/IP routes and their IMET routes.
func keysOf(ss ...*Subject) []string {
	var keys []string
	for _, s := range ss {
		for _, a := range s.Attachments {
			keys = append(keys, keysOfAttachment(a)...)
		}
	}
	return keys
}

func keysOfAttachment(a evpnv1alpha1.FabricAttachment) []string {
	r := routes.Route{Kind: routes.MACIP, VNI: uint32(a.VNI), Node: a.Node, MAC: a.MAC, IP: a.IP}
	return []string{r.Key(), imetOf(r).Key()}
}

// all returns every desired route, sorted.
func (x *index) all() []routes.Route {
	return routes.Sorted(slices.Collect(maps.Values(x.desired)))
}
