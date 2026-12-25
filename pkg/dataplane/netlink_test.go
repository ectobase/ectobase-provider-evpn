// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
)

var vtep = netip.MustParseAddr("192.0.2.1")

// tap is the Tap of name on VNI vni with q queues, for a guest of MAC
// 02:ec:00:00:00:<last>.
func tap(name string, vni uint32, q int, last byte) Tap {
	return Tap{Name: name, VNI: vni, MTU: 1450, Queues: q, Guard: Guard{
		MAC: net.HardwareAddr{2, 0xec, 0, 0, 0, last}, IP: netip.AddrFrom4([4]byte{10, 1, 0, last}),
		ServerMAC: serverMAC, ServerIP: netip.MustParseAddr("10.1.0.1"),
	}}
}

func readSysctl(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("/proc/sys/net/" + name)
	must(t, err)
	return strings.TrimSpace(string(b))
}

func TestNetlinkVNIAndTaps(t *testing.T) {
	userns.Require(t)
	dp := Netlink{}
	t.Cleanup(func() { _ = dp.DeleteTap("ectotest1"); _ = dp.DeleteTap("ectotest4"); _ = dp.DeleteVNI(41) })
	for range 2 { // idempotent
		if err := dp.EnsureVNI(41, "", vtep, 1450); err != nil {
			t.Fatal(err)
		}
	}
	vx, err := netlink.LinkByName("vx-41")
	if err != nil {
		t.Fatal(err)
	}
	v := vx.(*netlink.Vxlan)
	br, _ := netlink.LinkByName("br-41")
	if v.VxlanId != 41 || v.Port != VXLANPort || !v.Learning || !v.SrcAddr.Equal(vtep.AsSlice()) || v.MTU != 1450 || v.MasterIndex != br.Attrs().Index {
		t.Fatalf("vx-41: %+v", v)
	}
	if p, err := netlink.LinkGetProtinfo(v); err != nil || p.Learning || p.Flood || !p.NeighSuppress {
		t.Fatalf("vx-41's bridge port: %+v; want learning and flooding off, neigh_suppress on", p)
	}
	if v.Alias != Mark || br.Attrs().Alias != Mark {
		t.Fatalf("aliases %q, %q; want %q", v.Alias, br.Attrs().Alias, Mark)
	}
	for name, want := range map[string]string{
		"ipv6/conf/br-41/disable_ipv6": "1", "ipv6/conf/vx-41/disable_ipv6": "1",
		"ipv4/conf/br-41/arp_ignore": "8", "ipv4/conf/br-41/rp_filter": "1",
	} {
		if got := readSysctl(t, name); got != want {
			t.Errorf("%s = %s, want %s", name, got, want)
		}
	}
	for _, q := range []int{1, 4} {
		name := map[int]string{1: "ectotest1", 4: "ectotest4"}[q]
		for range 2 {
			if err := dp.EnsureTap(tap(name, 41, q, byte(q+1))); err != nil {
				t.Fatal(err)
			}
		}
		l, _ := netlink.LinkByName(name)
		tp := l.(*netlink.Tuntap)
		if tp.MasterIndex != br.Attrs().Index || tp.MTU != 1450 || tp.Alias != Mark {
			t.Fatalf("tap %s: master %d mtu %d alias %q", name, tp.MasterIndex, tp.MTU, tp.Alias)
		}
		if p, err := netlink.LinkGetProtinfo(tp); err != nil || p.Learning || !p.Flood {
			t.Fatalf("tap %s's bridge port: %+v; want learning off, flooding on", name, p)
		}
		if got := readSysctl(t, "ipv6/conf/"+name+"/disable_ipv6"); got != "1" {
			t.Fatalf("tap %s: disable_ipv6 %s", name, got)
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
	fdb, err := dp.ReadFDB(41)
	must(t, err)
	if want := map[string]string{"02:ec:00:00:00:02": "ectotest1", "02:ec:00:00:00:05": "ectotest4"}; !reflect.DeepEqual(fdb.Ports, want) {
		t.Fatalf("the taps' static entries: %v, want %v", fdb.Ports, want)
	}
	taps, _ := dp.Taps()
	vnis, _ := dp.VNIs()
	if !reflect.DeepEqual(taps, []string{"ectotest1", "ectotest4"}) || !reflect.DeepEqual(vnis, []uint32{41}) {
		t.Fatalf("Taps %v, VNIs %v", taps, vnis)
	}
	if err := dp.EnsureTap(tap("eth9", 41, 1, 9)); err == nil {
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
	if err := dp.EnsureVNI(42, "", vtep, 1450); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dp.DeleteTap("ectofdb"); _ = dp.DeleteVNI(42) })
	must(t, dp.EnsureTap(tap("ectofdb", 42, 1, 1)))
	want := FDB{
		Flood:   []string{"192.0.2.2", "192.0.2.3"},
		Unicast: map[string]string{"02:ec:00:00:00:02": "192.0.2.2", "02:ec:00:00:00:03": "192.0.2.3"},
		Ports:   map[string]string{"02:ec:00:00:00:01": "ectofdb", "02:ec:00:00:00:02": "vx-42", "02:ec:00:00:00:03": "vx-42"},
		Neigh:   map[string]string{"10.0.0.3": "02:ec:00:00:00:02"},
		Checked: true,
	}
	have, err := dp.ReadFDB(42)
	if err != nil || !have.Equal(FDB{Ports: map[string]string{"02:ec:00:00:00:01": "ectofdb"}, Checked: true}) {
		t.Fatalf("a new VNI's FDB: %+v, %v", have, err)
	}
	if err := dp.WriteFDB(42, have, want); err != nil {
		t.Fatal(err)
	}
	if got, err := dp.ReadFDB(42); err != nil || !got.Equal(want) {
		t.Fatalf("ReadFDB = %+v, %v; want %+v", got, err, want)
	}
	// The bridge's entries are static and sticky, the neighbours permanent.
	if out, _ := runOut("bridge", "fdb", "show", "br", "br-42"); !strings.Contains(out, "02:ec:00:00:00:02 dev vx-42 sticky master br-42 static") {
		t.Fatalf("no static sticky entry of 02:ec:00:00:00:02 on vx-42:\n%s", out)
	}
	if out, _ := runOut("ip", "neigh", "show", "dev", "br-42"); !strings.Contains(out, "PERMANENT") {
		t.Fatalf("the neighbour entries are not permanent: %s", out)
	}
	// An entry moved or lost behind the agent's back shows, and is repaired.
	vx, _ := netlink.LinkByName("vx-42")
	m2, _ := net.ParseMAC("02:ec:00:00:00:02")
	must(t, netlink.NeighDel(&netlink.Neigh{LinkIndex: vx.Attrs().Index, Family: unix.AF_BRIDGE, Flags: netlink.NTF_MASTER, HardwareAddr: m2}))
	cur, _ := dp.ReadFDB(42)
	if cur.Equal(want) {
		t.Fatal("a lost bridge entry does not show in ReadFDB")
	}
	must(t, dp.WriteFDB(42, cur, want))
	if got, _ := dp.ReadFDB(42); !got.Equal(want) {
		t.Fatalf("not repaired: %+v", got)
	}
	// A MAC moves from the VXLAN port to a tap (a promotion here).
	next := FDB{Flood: []string{"192.0.2.3"}, Unicast: map[string]string{"02:ec:00:00:00:03": "192.0.2.3"},
		Ports: map[string]string{"02:ec:00:00:00:02": "ectofdb", "02:ec:00:00:00:03": "vx-42"}, Neigh: map[string]string{}, Checked: true}
	cur, _ = dp.ReadFDB(42)
	if err := dp.WriteFDB(42, cur, next); err != nil {
		t.Fatal(err)
	}
	if got, _ := dp.ReadFDB(42); !got.Equal(next) {
		t.Fatalf("after the update ReadFDB = %+v, want %+v", got, next)
	}
}

// TestNeighEntriesSurviveGC: the bridge's neighbour entries are not
// collected by the kernel: forced GC (above gc_thresh2, 512 by default, in
// a table all namespaces share) takes NOARP entries at once.
func TestNeighEntriesSurviveGC(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		must(t, Netlink{}.EnsureVNI(46, "", vtep, 1450))
		want := FDB{Neigh: map[string]string{}}
		for i := range 700 {
			want.Neigh[fmt.Sprintf("10.2.%d.%d", i/250, i%250+1)] = fmt.Sprintf("02:ec:00:00:%02x:%02x", i/256, i%256)
		}
		have, _ := Netlink{}.ReadFDB(46)
		must(t, Netlink{}.WriteFDB(46, have, want))
		time.Sleep(6 * time.Second) // the forced GC runs at most every 5 s
		more := FDB{Neigh: map[string]string{"10.3.0.1": "02:ec:00:00:ff:01"}}
		for ip, m := range want.Neigh {
			more.Neigh[ip] = m
		}
		have, _ = Netlink{}.ReadFDB(46)
		must(t, Netlink{}.WriteFDB(46, have, more))
		got, _ := Netlink{}.ReadFDB(46)
		if len(got.Neigh) != len(more.Neigh) {
			t.Errorf("%d of %d neighbour entries left after the kernel's GC", len(got.Neigh), len(more.Neigh))
		}
	})
}

// TestSweepListsOnlyTheAgentsDevices: VNIs and Taps list only marked
// devices of canonical names, a VXLAN device only with its name's id.
func TestSweepListsOnlyTheAgentsDevices(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		for _, v := range []struct {
			name string
			id   int
		}{{"vx-0100", 100}, {"vx-7", 8}, {"vx-9", 9}} {
			must(t, netlink.LinkAdd(&netlink.Vxlan{LinkAttrs: netlink.LinkAttrs{Name: v.name}, VxlanId: v.id, Port: 4789}))
			l, _ := netlink.LinkByName(v.name)
			if v.name != "vx-9" {
				must(t, netlink.LinkSetAlias(l, Mark))
			}
		}
		must(t, netlink.LinkAdd(&netlink.Tuntap{LinkAttrs: netlink.LinkAttrs{Name: "ectoforeign"}, Mode: netlink.TUNTAP_MODE_TAP, Flags: netlink.TUNTAP_NO_PI}))
		must(t, Netlink{}.EnsureVNI(48, "", vtep, 1450))
		must(t, Netlink{}.EnsureTap(tap("ectoours", 48, 1, 2)))
		vnis, _ := Netlink{}.VNIs()
		taps, _ := Netlink{}.Taps()
		if !reflect.DeepEqual(vnis, []uint32{48}) || !reflect.DeepEqual(taps, []string{"ectoours"}) {
			t.Errorf("VNIs %v, taps %v; want only the agent's [48], [ectoours]", vnis, taps)
		}
		must(t, Netlink{}.DeleteTap("ectoforeign"))
		must(t, Netlink{}.DeleteVNI(9))
		for _, n := range []string{"ectoforeign", "vx-9"} {
			if _, err := netlink.LinkByName(n); err != nil {
				t.Errorf("%s, not the agent's, was deleted", n)
			}
		}
	})
}

// TestAdoptedVXLANIsMadeAgain: an adopted vx-<vni> of another id, port
// or source is made again.
func TestAdoptedVXLANIsMadeAgain(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		must(t, netlink.LinkAdd(&netlink.Vxlan{LinkAttrs: netlink.LinkAttrs{Name: "vx-44"}, VxlanId: 45, Port: 8472, Learning: true}))
		must(t, Netlink{}.EnsureVNI(44, "", vtep, 1450))
		l, _ := netlink.LinkByName("vx-44")
		v := l.(*netlink.Vxlan)
		br, _ := netlink.LinkByName("br-44")
		if v.VxlanId != 44 || v.Port != VXLANPort || !v.Learning || !v.SrcAddr.Equal(vtep.AsSlice()) || v.MasterIndex != br.Attrs().Index {
			t.Errorf("adopted vx-44: id %d port %d learning %v local %v master %d", v.VxlanId, v.Port, v.Learning, v.SrcAddr, v.MasterIndex)
		}
		must(t, netlink.LinkAdd(&netlink.Dummy{LinkAttrs: netlink.LinkAttrs{Name: "vx-49"}}))
		if err := (Netlink{}).EnsureVNI(49, "", vtep, 1450); err == nil {
			t.Error("a vx-49 that is not a VXLAN device was adopted")
		}
	})
}

// TestTapInUseIsKept: a tap a VM holds is never made again under it, nor
// given a queue by the agent, whatever its queues.
func TestTapInUseIsKept(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		must(t, Netlink{}.EnsureVNI(45, "", vtep, 1450))
		must(t, Netlink{}.EnsureTap(tap("ectoinuse", 45, 1, 2)))
		fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
		must(t, err)
		defer func() { _ = unix.Close(fd) }()
		ifr, _ := unix.NewIfreq("ectoinuse")
		ifr.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
		must(t, unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr))
		before, _ := netlink.LinkByName("ectoinuse")
		must(t, Netlink{}.EnsureTap(tap("ectoinuse", 45, 2, 2)))
		after, err := netlink.LinkByName("ectoinuse")
		if err != nil || after.Attrs().Index != before.Attrs().Index {
			t.Errorf("the tap a VM holds was made again under it: index %d, now %v (%v)", before.Attrs().Index, after, err)
		}
	})
}

// TestNetlinkTapWithTheOtherQueueFlagIsReplaced: a tap adopted with the
// other multi-queue flag, and no one using it, is made again, so
// cloud-hypervisor can open it.
func TestNetlinkTapWithTheOtherQueueFlagIsReplaced(t *testing.T) {
	userns.Require(t)
	dp := Netlink{}
	must(t, dp.EnsureVNI(43, "", vtep, 1450))
	t.Cleanup(func() { _ = dp.DeleteTap("ectotest9"); _ = dp.DeleteVNI(43) })
	must(t, dp.EnsureTap(tap("ectotest9", 43, 1, 9)))
	must(t, dp.EnsureTap(tap("ectotest9", 43, 2, 9)))
	l, _ := netlink.LinkByName("ectotest9")
	if l.(*netlink.Tuntap).Flags&netlink.TUNTAP_MULTI_QUEUE == 0 {
		t.Fatal("the tap is not multi-queue")
	}
}

// TestTapInUseReportsItsVM (final review m6): TapInUse tells a tap a VM
// has open, single- and multi-queue, from one no one has open, and the
// VNI of its bridge.
func TestTapInUseReportsItsVM(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		must(t, Netlink{}.EnsureVNI(46, "", vtep, 1450))
		for _, q := range []int{1, 2} {
			name := fmt.Sprintf("ectobusy%d", q)
			must(t, Netlink{}.EnsureTap(tap(name, 46, q, byte(10+q))))
			if vni, busy, err := (Netlink{}).TapInUse(name); err != nil || busy || vni != 46 {
				t.Fatalf("%s, closed: vni %d, in use %v, %v; want 46, false", name, vni, busy, err)
			}
			fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
			must(t, err)
			ifr, _ := unix.NewIfreq(name)
			flags := uint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
			if q > 1 {
				flags |= unix.IFF_MULTI_QUEUE
			}
			ifr.SetUint16(flags)
			must(t, unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr))
			if vni, busy, err := (Netlink{}).TapInUse(name); err != nil || !busy || vni != 46 {
				t.Errorf("%s, open: vni %d, in use %v, %v; want 46, true", name, vni, busy, err)
			}
			_ = unix.Close(fd)
		}
	})
}

// With SysctlDir the devices' sysctls are written there: a container
// cannot have the host's /proc/sys/net mounted writable at /proc/sys/net
// (runc refuses mounts inside /proc), so it mounts it elsewhere.
func TestNetlinkWritesSysctlsUnderSysctlDir(t *testing.T) {
	userns.Require(t)
	dir := t.TempDir()
	for _, d := range []string{"ipv6/conf/br-43", "ipv6/conf/vx-43", "ipv6/conf/ectotest5", "ipv4/conf/br-43"} {
		must(t, os.MkdirAll(filepath.Join(dir, d), 0o755))
	}
	// As the kernel's, the files exist (readable without CAP_DAC_OVERRIDE).
	for _, f := range []string{"ipv6/conf/br-43/disable_ipv6", "ipv6/conf/vx-43/disable_ipv6", "ipv6/conf/ectotest5/disable_ipv6",
		"ipv4/conf/br-43/arp_ignore", "ipv4/conf/br-43/rp_filter", "ipv4/conf/br-43/drop_unicast_in_l2_multicast"} {
		must(t, os.WriteFile(filepath.Join(dir, f), []byte("0"), 0o644))
	}
	dp := Netlink{SysctlDir: dir}
	t.Cleanup(func() { _ = dp.DeleteTap("ectotest5"); _ = dp.DeleteVNI(43) })
	must(t, dp.EnsureVNI(43, "", vtep, 1450))
	must(t, dp.EnsureTap(tap("ectotest5", 43, 1, 5)))
	for name, want := range map[string]string{
		"ipv6/conf/br-43/disable_ipv6": "1", "ipv6/conf/vx-43/disable_ipv6": "1", "ipv6/conf/ectotest5/disable_ipv6": "1",
		"ipv4/conf/br-43/arp_ignore": "8", "ipv4/conf/br-43/rp_filter": "1", "ipv4/conf/br-43/drop_unicast_in_l2_multicast": "1",
	} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || string(b) != want {
			t.Errorf("%s: %q, %v; want %s", name, b, err, want)
		}
		// The namespace's own are not touched.
		if got := readSysctl(t, name); name == "ipv4/conf/br-43/arp_ignore" && got == want {
			t.Errorf("/proc/sys/net/%s = %s: written there too", name, got)
		}
	}
}

// TestABridgeIsOneNetworks: the bridge names its network, is refused to another one, and
// is the agent's to list and to delete as before.
func TestABridgeIsOneNetworks(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		dp, uid := Netlink{}, "0b1c2d3e-0000-4000-8000-000000000001"
		of := func(when, want string, there bool) {
			t.Helper()
			if got, ok, err := dp.NetworkOf(46); err != nil || got != want || ok != there {
				t.Errorf("%s: network %q, there %v (%v), want %q, %v", when, got, ok, err, want, there)
			}
		}
		of("before", "", false)
		for range 2 {
			must(t, dp.EnsureVNI(46, uid, vtep, 1450))
		}
		of("made", uid, true)
		for _, other := range []string{"", uid + "2"} {
			if err := dp.EnsureVNI(46, other, vtep, 1450); err == nil {
				t.Errorf("the bridge was given to network %q as well", other)
			}
		}
		of("refused to others", uid, true)
		if vnis, err := dp.VNIs(); err != nil || !reflect.DeepEqual(vnis, []uint32{46}) {
			t.Errorf("VNIs %v (%v), want [46]", vnis, err)
		}
		if got, err := Exempted(); err != nil || !reflect.DeepEqual(got, []string{"br-46"}) {
			t.Errorf("exempted %v (%v), want br-46", got, err)
		}
		must(t, dp.DeleteVNI(46))
		of("deleted", "", false)
	})
}

// TestABridgeWithoutItsVXLANIsListed: a bridge that EnsureVNI made is the agent's
// also if the VXLAN device could not be made, and one that it did not mark is not.
func TestABridgeWithoutItsVXLANIsListed(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		// Another device has the VNI and port, so the kernel refuses vx-46.
		must(t, netlink.LinkAdd(&netlink.Vxlan{LinkAttrs: netlink.LinkAttrs{Name: "taken"}, VxlanId: 46, SrcAddr: vtep.AsSlice(), Port: VXLANPort}))
		must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-47"}}))
		if err := (Netlink{}).EnsureVNI(46, "", vtep, 1450); err == nil {
			t.Fatal("two VXLAN devices with one VNI and port")
		}
		if vnis, err := (Netlink{}).VNIs(); err != nil || !reflect.DeepEqual(vnis, []uint32{46}) {
			t.Errorf("VNIs %v (%v), want [46]", vnis, err)
		}
		for _, vni := range []uint32{46, 47} {
			must(t, Netlink{}.DeleteVNI(vni))
		}
		if _, err := netlink.LinkByName("br-46"); err == nil {
			t.Error("the agent's bridge br-46 is left")
		}
		for _, name := range []string{"br-47", "taken"} {
			if _, err := netlink.LinkByName(name); err != nil {
				t.Errorf("%s, not the agent's, was deleted", name)
			}
		}
	})
}
