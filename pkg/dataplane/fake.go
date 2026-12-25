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
	mu    sync.Mutex
	vnis  map[uint32]uint32 // vni → mtu
	nets  map[uint32]string // vni → network
	taps  map[string]Tap
	fdb   map[uint32]FDB
	inUse map[string]bool
	// Writes counts WriteFDB calls.
	Writes int
	// Fail, when it returns an error for a call ("EnsureVNI 7",
	// "EnsureTap <name>", "DeleteTap <name>", "DeleteVNI 7", "NetworkOf 7",
	// "ReadFDB 7", "WriteFDB 7"), fails that call.
	Fail func(call string) error
}

// NewFake returns an empty Fake.
func NewFake() *Fake {
	return &Fake{vnis: map[uint32]uint32{}, nets: map[uint32]string{}, taps: map[string]Tap{}, fdb: map[uint32]FDB{}}
}

func (f *Fake) fail(format string, args ...any) error {
	if f.Fail == nil {
		return nil
	}
	return f.Fail(fmt.Sprintf(format, args...))
}

func (f *Fake) EnsureVNI(vni uint32, network string, _ netip.Addr, mtu uint32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail("EnsureVNI %d", vni); err != nil {
		return err
	}
	if _, ok := f.vnis[vni]; !ok {
		f.nets[vni], f.fdb[vni] = network, FDB{Checked: true} // as Netlink makes a new one
	} else if of := f.nets[vni]; of != network {
		return fmt.Errorf("bridge of VNI %d was made for network %q, not for %q", vni, of, network)
	}
	f.vnis[vni] = mtu
	return nil
}

func (f *Fake) NetworkOf(vni uint32) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail("NetworkOf %d", vni); err != nil {
		return "", false, err
	}
	_, ok := f.vnis[vni]
	return f.nets[vni], ok, nil
}

func (f *Fake) DeleteVNI(vni uint32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail("DeleteVNI %d", vni); err != nil {
		return err
	}
	delete(f.vnis, vni)
	delete(f.nets, vni)
	delete(f.fdb, vni)
	return nil
}

func (f *Fake) EnsureTap(t Tap) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail("EnsureTap %s", t.Name); err != nil {
		return err
	}
	if _, ok := f.vnis[t.VNI]; !ok {
		return fmt.Errorf("tap %s: no bridge for VNI %d", t.Name, t.VNI)
	}
	if err := t.Guard.validate(); err != nil {
		return err
	}
	f.taps[t.Name] = t
	fdb := f.fdb[t.VNI]
	if fdb.Ports == nil {
		fdb.Ports = map[string]string{}
	}
	if _, ok := fdb.Ports[t.Guard.MAC.String()]; !ok {
		fdb.Ports[t.Guard.MAC.String()] = t.Name
	}
	f.fdb[t.VNI] = fdb
	return nil
}

func (f *Fake) DeleteTap(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail("DeleteTap %s", name); err != nil {
		return err
	}
	if t, ok := f.taps[name]; ok {
		fdb := f.fdb[t.VNI]
		for m, p := range fdb.Ports {
			if p == name {
				delete(fdb.Ports, m)
			}
		}
	}
	delete(f.taps, name)
	return nil
}

// Tap returns the tap name as last ensured.
func (f *Fake) Tap(name string) (Tap, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.taps[name]
	return t, ok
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
	if err := f.fail("ReadFDB %d", vni); err != nil {
		return FDB{}, err
	}
	if _, ok := f.vnis[vni]; !ok {
		return FDB{}, fmt.Errorf("no devices for VNI %d", vni)
	}
	return clone(f.fdb[vni]), nil
}

func (f *Fake) WriteFDB(vni uint32, _, want FDB) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail("WriteFDB %d", vni); err != nil {
		return err
	}
	if _, ok := f.vnis[vni]; !ok {
		return fmt.Errorf("no devices for VNI %d", vni)
	}
	for m, p := range want.Ports {
		if _, ok := f.taps[p]; !ok && p != VXLANName(vni) {
			return fmt.Errorf("%s of %s: no such port", p, m)
		}
	}
	f.Writes++
	f.fdb[vni] = clone(want)
	return nil
}

func clone(f FDB) FDB {
	return FDB{Flood: slices.Clone(f.Flood), Unicast: orEmpty(maps.Clone(f.Unicast)), Ports: orEmpty(maps.Clone(f.Ports)), Neigh: orEmpty(maps.Clone(f.Neigh)), Checked: f.Checked}
}

func orEmpty(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// SetInUse marks the tap as one a VM has open (TapInUse).
func (f *Fake) SetInUse(name string, inUse bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inUse == nil {
		f.inUse = map[string]bool{}
	}
	f.inUse[name] = inUse
}

func (f *Fake) TapInUse(name string) (uint32, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.taps[name].VNI, f.inUse[name], nil
}
