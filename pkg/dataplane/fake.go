// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"sync"
)

// Fake is a Dataplane in memory, for tests.
type Fake struct {
	mu   sync.Mutex
	vnis map[uint32]uint32 // vni → mtu
	taps map[string]uint32 // tap → vni
	fdb  map[uint32]FDB
	// Writes counts WriteFDB calls.
	Writes int
}

// NewFake returns an empty Fake.
func NewFake() *Fake {
	return &Fake{vnis: map[uint32]uint32{}, taps: map[string]uint32{}, fdb: map[uint32]FDB{}}
}

func (f *Fake) EnsureVNI(vni uint32, _ netip.Addr, mtu uint32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.vnis[vni] = mtu
	return nil
}

func (f *Fake) DeleteVNI(vni uint32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.vnis, vni)
	delete(f.fdb, vni)
	return nil
}

func (f *Fake) EnsureTap(name string, vni uint32, _ uint32, _ int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.vnis[vni]; !ok {
		return fmt.Errorf("tap %s: no bridge for VNI %d", name, vni)
	}
	f.taps[name] = vni
	return nil
}

func (f *Fake) DeleteTap(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.taps, name)
	return nil
}

func (f *Fake) VNIs() ([]uint32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.vnis)), nil
}

func (f *Fake) Taps() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.taps)), nil
}

func (f *Fake) ReadFDB(vni uint32) (FDB, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.vnis[vni]; !ok {
		return FDB{}, fmt.Errorf("no devices for VNI %d", vni)
	}
	got := f.fdb[vni]
	return FDB{Flood: slices.Clone(got.Flood), Unicast: maps.Clone(got.Unicast), Neigh: maps.Clone(got.Neigh)}, nil
}

func (f *Fake) WriteFDB(vni uint32, _, want FDB) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.vnis[vni]; !ok {
		return fmt.Errorf("no devices for VNI %d", vni)
	}
	f.Writes++
	f.fdb[vni] = FDB{Flood: slices.Clone(want.Flood), Unicast: maps.Clone(want.Unicast), Neigh: maps.Clone(want.Neigh)}
	return nil
}
