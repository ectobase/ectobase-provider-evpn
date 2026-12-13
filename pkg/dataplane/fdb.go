// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package dataplane is the agent's kernel dataplane: per VNI a bridge
// br-<vni> and a VXLAN device vx-<vni> (nolearning, the local VTEP,
// dstport 4789; bridge-port learning off, neigh_suppress on), per
// attachment a tap enslaved to the bridge, and the forwarding state the
// fabric's routes call for: the FDB of the VXLAN device and the bridge's
// neighbour entries.
package dataplane

import (
	"maps"
	"net/netip"
	"slices"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// FDB is one VNI's forwarding state.
type FDB struct {
	// Flood are the remote VTEPs that get broadcast, unknown unicast and
	// multicast frames: an all-zero FDB entry appended for each.
	Flood []string
	// Unicast is where each remote MAC lives: an FDB entry of the VXLAN
	// device with dst, and a static entry of the bridge on the VXLAN port.
	Unicast map[string]string
	// Neigh are the bridge's neighbour entries (IP to MAC), from which it
	// answers ARP for remote addresses (neigh_suppress).
	Neigh map[string]string
}

// Equal reports whether f and g are the same state.
func (f FDB) Equal(g FDB) bool {
	return slices.Equal(f.Flood, g.Flood) && maps.Equal(f.Unicast, g.Unicast) && maps.Equal(f.Neigh, g.Neigh)
}

// Local is an attachment plumbed on this host.
type Local struct {
	MAC string
	// Active: not a migration target waiting for its promotion. An active
	// local MAC is forwarded on the bridge, never into the fabric.
	Active bool
}

// Desired returns, for each local VNI, the forwarding state the routes
// call for on the host whose VTEP is self:
//   - Flood: the nodes of the VNI's IMET routes, other than self;
//   - Unicast: for each MAC, the node of its best route (routes.Better)
//     among those of other nodes, unless an active local attachment has
//     the MAC;
//   - Neigh: the IP to MAC entry of each such route that has an IP.
func Desired(self netip.Addr, locals map[uint32][]Local, rs []routes.Route) map[uint32]FDB {
	out := make(map[uint32]FDB, len(locals))
	activeLocal := map[uint32]map[string]bool{}
	for vni, ls := range locals {
		out[vni] = FDB{Unicast: map[string]string{}, Neigh: map[string]string{}}
		activeLocal[vni] = map[string]bool{}
		for _, l := range ls {
			if l.Active {
				activeLocal[vni][l.MAC] = true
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
			if activeLocal[r.VNI][r.MAC] {
				continue
			}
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
		for mac, r := range best[vni] {
			f.Unicast[mac] = r.Node
			if r.IP != "" {
				f.Neigh[r.IP] = mac
			}
		}
		out[vni] = f
	}
	return out
}
