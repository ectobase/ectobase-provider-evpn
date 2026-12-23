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
//   - by (VNI, MAC), the subjects with a live route of that MAC;
//   - by node, the subjects with an attachment there, and the subjects
//     whose address fences cut it off: an attachment on a node with an
//     address fence is not originated.
type index struct {
	subjects map[string]*Subject
	// routes are each subject's MAC/IP routes, as originated; live are
	// all of them, those held on a cut-off node included (macs counts
	// those: a held attachment keeps its MAC).
	routes  map[string][]routes.Route
	live    map[string][]routes.Route
	desired map[string]routes.Route
	macip   map[string]map[string]routes.Route
	imet    map[string]*counted
	macs    map[vniMAC]map[string]int
	// onNode are the subjects with an attachment on each node.
	onNode map[string]map[string]bool
	// fenced are, by node, the subjects with an address fence of it.
	fenced map[string]map[string]bool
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
		subjects: map[string]*Subject{}, routes: map[string][]routes.Route{}, live: map[string][]routes.Route{}, desired: map[string]routes.Route{},
		macip: map[string]map[string]routes.Route{}, imet: map[string]*counted{}, macs: map[vniMAC]map[string]int{},
		onNode: map[string]map[string]bool{}, fenced: map[string]map[string]bool{},
	}
}

func imetOf(r routes.Route) routes.Route {
	return routes.Route{Kind: routes.IMET, VNI: r.VNI, Node: r.Node}
}

// cutOff reports whether an address fence stands for node.
func (x *index) cutOff(node string) bool { return len(x.fenced[node]) > 0 }

// set makes s the subject of key (nil: none) and returns the keys of the
// routes whose desired state may have changed: its own, and, when its
// address fences changed, those of every subject on the nodes they cut
// off or let go.
func (x *index) set(key string, s *Subject) []string {
	var nodes []string // whose cut-off changed
	if old := x.subjects[key]; old != nil {
		for _, a := range old.Attachments {
			delete(x.onNode[a.Node], key)
			if len(x.onNode[a.Node]) == 0 {
				delete(x.onNode, a.Node)
			}
		}
		for _, n := range old.cutOff() {
			was := x.cutOff(n)
			delete(x.fenced[n], key)
			if len(x.fenced[n]) == 0 {
				delete(x.fenced, n)
			}
			if was != x.cutOff(n) {
				nodes = append(nodes, n)
			}
		}
	}
	changed := x.unroute(key)
	delete(x.subjects, key)
	if s != nil {
		x.subjects[key] = s
		for _, a := range s.Attachments {
			if x.onNode[a.Node] == nil {
				x.onNode[a.Node] = map[string]bool{}
			}
			x.onNode[a.Node][key] = true
		}
		for _, n := range s.cutOff() {
			was := x.cutOff(n)
			if x.fenced[n] == nil {
				x.fenced[n] = map[string]bool{}
			}
			x.fenced[n][key] = true
			if was != x.cutOff(n) {
				nodes = append(nodes, n)
			}
		}
		changed = append(changed, x.route(key)...)
	}
	slices.Sort(nodes)
	for _, n := range slices.Compact(nodes) {
		for _, k := range slices.Sorted(maps.Keys(x.onNode[n])) {
			if k != key {
				changed = append(changed, x.unroute(k)...)
				changed = append(changed, x.route(k)...)
			}
		}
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
	}
	delete(x.routes, key)
	for _, r := range x.live[key] {
		vm := vniMAC{r.VNI, r.MAC}
		if x.macs[vm][key]--; x.macs[vm][key] <= 0 {
			delete(x.macs[vm], key)
			if len(x.macs[vm]) == 0 {
				delete(x.macs, vm)
			}
		}
	}
	delete(x.live, key)
	return changed
}

// route adds subject key's routes, but those of nodes an address fence
// cuts off, to the index and returns their keys.
func (x *index) route(key string) []string {
	s := x.subjects[key]
	if s == nil {
		return nil
	}
	live := s.routes()
	for _, r := range live {
		vm := vniMAC{r.VNI, r.MAC}
		if x.macs[vm] == nil {
			x.macs[vm] = map[string]int{}
		}
		x.macs[vm][key]++
	}
	if len(live) > 0 {
		x.live[key] = live
	}
	rs := slices.DeleteFunc(slices.Clone(live), func(r routes.Route) bool { return x.cutOff(r.Node) })
	if len(rs) == 0 {
		return nil
	}
	x.routes[key] = rs
	var changed []string
	for _, r := range rs {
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

// user returns a subject other than key with a live route of mac on vni,
// "" if none.
func (x *index) user(key string, vni uint32, mac string) string {
	for _, k := range slices.Sorted(maps.Keys(x.macs[vniMAC{vni, mac}])) {
		if k != key {
			return k
		}
	}
	return ""
}

// fencers returns the keys of the subjects with an address fence.
func (x *index) fencers() []string {
	set := map[string]bool{}
	for _, ks := range x.fenced {
		for k := range ks {
			set[k] = true
		}
	}
	return slices.Sorted(maps.Keys(set))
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
