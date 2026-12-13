// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"net/netip"
	"reflect"
	"testing"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
)

var vtep = netip.MustParseAddr("192.0.2.1")

func TestNetlinkVNIAndTaps(t *testing.T) {
	userns.Require(t)
	dp := Netlink{}
	t.Cleanup(func() { _ = dp.DeleteTap("ectotest1"); _ = dp.DeleteTap("ectotest4"); _ = dp.DeleteVNI(41) })
	for range 2 { // idempotent
		if err := dp.EnsureVNI(41, vtep, 1450); err != nil {
			t.Fatal(err)
		}
	}
	vx, err := netlink.LinkByName("vx-41")
	if err != nil {
		t.Fatal(err)
	}
	v := vx.(*netlink.Vxlan)
	br, _ := netlink.LinkByName("br-41")
	if v.VxlanId != 41 || v.Port != VXLANPort || v.Learning || !v.SrcAddr.Equal(vtep.AsSlice()) || v.MTU != 1450 || v.MasterIndex != br.Attrs().Index {
		t.Fatalf("vx-41: %+v", v)
	}
	if p := v.Attrs().Protinfo; p != nil && (p.Learning || !p.NeighSuppress) {
		t.Fatalf("vx-41's bridge port: learning %v, neigh_suppress %v; want off, on", p.Learning, p.NeighSuppress)
	}
	for _, q := range []int{1, 4} {
		name := map[int]string{1: "ectotest1", 4: "ectotest4"}[q]
		for range 2 {
			if err := dp.EnsureTap(name, 41, 1450, q); err != nil {
				t.Fatal(err)
			}
		}
		l, _ := netlink.LinkByName(name)
		tap := l.(*netlink.Tuntap)
		// The kernel reports no tun flags of a tap no one has open; the
		// reopen below checks them as cloud-hypervisor needs them.
		if tap.MasterIndex != br.Attrs().Index || tap.MTU != 1450 {
			t.Fatalf("tap %s: master %d mtu %d", name, tap.MasterIndex, tap.MTU)
		}
		// cloud-hypervisor opens every queue (pkg/tapdev of the CH provider).
		flags := uint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
		if q > 1 {
			flags |= unix.IFF_MULTI_QUEUE
		}
		for i := range q {
			fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			ifr, _ := unix.NewIfreq(name)
			ifr.SetUint16(flags)
			if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr); err != nil {
				t.Fatalf("opening queue %d of %s as cloud-hypervisor does: %v", i, name, err)
			}
			t.Cleanup(func() { _ = unix.Close(fd) })
		}
	}
	taps, _ := dp.Taps()
	vnis, _ := dp.VNIs()
	if !reflect.DeepEqual(taps, []string{"ectotest1", "ectotest4"}) || !reflect.DeepEqual(vnis, []uint32{41}) {
		t.Fatalf("Taps %v, VNIs %v", taps, vnis)
	}
	if err := dp.EnsureTap("eth9", 41, 1450, 1); err == nil {
		t.Fatal("a tap without the agent's prefix was made")
	}
	for _, name := range taps {
		if err := dp.DeleteTap(name); err != nil {
			t.Fatal(err)
		}
	}
	if err := dp.DeleteVNI(41); err != nil {
		t.Fatal(err)
	}
	if err := dp.DeleteVNI(41); err != nil {
		t.Fatalf("deleting a gone VNI: %v", err)
	}
	if taps, _ := dp.Taps(); len(taps) != 0 {
		t.Fatalf("taps left: %v", taps)
	}
}

func TestNetlinkFDB(t *testing.T) {
	userns.Require(t)
	dp := Netlink{}
	if err := dp.EnsureVNI(42, vtep, 1450); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dp.DeleteVNI(42) })
	want := FDB{
		Flood:   []string{"192.0.2.2", "192.0.2.3"},
		Unicast: map[string]string{"02:ec:00:00:00:02": "192.0.2.2", "02:ec:00:00:00:03": "192.0.2.3"},
		Neigh:   map[string]string{"10.0.0.3": "02:ec:00:00:00:02"},
	}
	have, err := dp.ReadFDB(42)
	if err != nil || !have.Equal(FDB{}) {
		t.Fatalf("a new VNI's FDB: %+v, %v", have, err)
	}
	if err := dp.WriteFDB(42, have, want); err != nil {
		t.Fatal(err)
	}
	if got, err := dp.ReadFDB(42); err != nil || !got.Equal(want) {
		t.Fatalf("ReadFDB = %+v, %v; want %+v", got, err, want)
	}
	// The bridge has a static entry on the VXLAN port for each unicast MAC.
	vx, _ := netlink.LinkByName("vx-42")
	entries, _ := netlink.NeighList(vx.Attrs().Index, unix.AF_BRIDGE)
	masters := 0
	for _, e := range entries {
		if e.Flags&netlink.NTF_SELF == 0 && e.State&netlink.NUD_NOARP != 0 {
			masters++
		}
	}
	if masters < 2 {
		t.Fatalf("%d static bridge entries on vx-42, want one per unicast MAC (2): %+v", masters, entries)
	}
	next := FDB{Flood: []string{"192.0.2.3"}, Unicast: map[string]string{"02:ec:00:00:00:02": "192.0.2.3"}, Neigh: map[string]string{}}
	cur, _ := dp.ReadFDB(42)
	if err := dp.WriteFDB(42, cur, next); err != nil {
		t.Fatal(err)
	}
	if got, _ := dp.ReadFDB(42); !got.Equal(next) {
		t.Fatalf("after the update ReadFDB = %+v, want %+v", got, next)
	}
}

// TestNetlinkTapWithTheOtherQueueFlagIsReplaced: a tap adopted with the
// other multi-queue flag is made again, so cloud-hypervisor can open it.
func TestNetlinkTapWithTheOtherQueueFlagIsReplaced(t *testing.T) {
	userns.Require(t)
	dp := Netlink{}
	must(t, dp.EnsureVNI(43, vtep, 1450))
	t.Cleanup(func() { _ = dp.DeleteTap("ectotest9"); _ = dp.DeleteVNI(43) })
	must(t, dp.EnsureTap("ectotest9", 43, 1450, 1))
	must(t, dp.EnsureTap("ectotest9", 43, 1450, 2))
	if err := probeTap("ectotest9", 2); err != nil {
		t.Fatalf("the tap does not open multi-queue: %v", err)
	}
}
