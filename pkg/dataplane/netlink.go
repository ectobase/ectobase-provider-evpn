// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strings"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

// VXLANPort is the VXLAN UDP port (IANA).
const VXLANPort = 4789

// Netlink is the Dataplane of the running kernel. It needs CAP_NET_ADMIN
// in the network namespace's user namespace: root, or `unshare -rn`.
type Netlink struct{}

var _ Dataplane = Netlink{}

func notFound(err error) bool {
	var nf netlink.LinkNotFoundError
	return errors.As(err, &nf)
}

func (Netlink) EnsureVNI(vni uint32, local netip.Addr, mtu uint32) error {
	br, err := netlink.LinkByName(BridgeName(vni))
	if notFound(err) {
		err = netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: BridgeName(vni), MTU: int(mtu)}})
		if err == nil {
			br, err = netlink.LinkByName(BridgeName(vni))
		}
	}
	if err != nil {
		return fmt.Errorf("bridge %s: %w", BridgeName(vni), err)
	}
	vx, err := netlink.LinkByName(VXLANName(vni))
	if notFound(err) {
		err = netlink.LinkAdd(&netlink.Vxlan{
			LinkAttrs: netlink.LinkAttrs{Name: VXLANName(vni), MTU: int(mtu)},
			VxlanId:   int(vni), SrcAddr: net.IP(local.AsSlice()), Port: VXLANPort, Learning: false,
		})
		if err == nil {
			vx, err = netlink.LinkByName(VXLANName(vni))
		}
	}
	if err != nil {
		return fmt.Errorf("vxlan %s: %w", VXLANName(vni), err)
	}
	for _, step := range []struct {
		what string
		do   func() error
	}{
		{"mtu of " + BridgeName(vni), func() error { return setMTU(br, mtu) }},
		{"mtu of " + VXLANName(vni), func() error { return setMTU(vx, mtu) }},
		{"master of " + VXLANName(vni), func() error { return netlink.LinkSetMaster(vx, br) }},
		{"learning off on " + VXLANName(vni), func() error { return netlink.LinkSetLearning(vx, false) }},
		{"neigh_suppress on " + VXLANName(vni), func() error { return netlink.LinkSetBrNeighSuppress(vx, true) }},
		{"up " + BridgeName(vni), func() error { return netlink.LinkSetUp(br) }},
		{"up " + VXLANName(vni), func() error { return netlink.LinkSetUp(vx) }},
	} {
		if err := step.do(); err != nil {
			return fmt.Errorf("%s: %w", step.what, err)
		}
	}
	return nil
}

func setMTU(l netlink.Link, mtu uint32) error {
	if l.Attrs().MTU == int(mtu) {
		return nil
	}
	return netlink.LinkSetMTU(l, int(mtu))
}

func (Netlink) DeleteVNI(vni uint32) error {
	for _, name := range []string{VXLANName(vni), BridgeName(vni)} {
		if err := deleteLink(name); err != nil {
			return err
		}
	}
	return nil
}

func deleteLink(name string) error {
	l, err := netlink.LinkByName(name)
	if notFound(err) {
		return nil
	}
	if err == nil {
		err = netlink.LinkDel(l)
	}
	if err != nil {
		return fmt.Errorf("deleting %s: %w", name, err)
	}
	return nil
}

// EnsureTap creates the tap with the flags cloud-hypervisor opens it with
// (IFF_TAP|IFF_NO_PI|IFF_VNET_HDR, and IFF_MULTI_QUEUE with more than one
// queue pair): TUNSETIFF refuses a tap whose multi-queue flag differs.
func (Netlink) EnsureTap(name string, vni uint32, mtu uint32, queues int) error {
	if !strings.HasPrefix(name, TapPrefix) {
		return fmt.Errorf("tap %s: not an agent's tap (%s…)", name, TapPrefix)
	}
	queues = max(queues, 1)
	l, err := netlink.LinkByName(name)
	if notFound(err) {
		flags := netlink.TUNTAP_NO_PI | netlink.TUNTAP_VNET_HDR
		if queues > 1 {
			flags |= netlink.TUNTAP_MULTI_QUEUE
		}
		tap := &netlink.Tuntap{LinkAttrs: netlink.LinkAttrs{Name: name, MTU: int(mtu)}, Mode: netlink.TUNTAP_MODE_TAP, Flags: flags, Queues: queues}
		err = netlink.LinkAdd(tap)
		for _, f := range tap.Fds {
			_ = f.Close()
		}
		if err == nil {
			l, err = netlink.LinkByName(name)
		}
	}
	if err != nil {
		return fmt.Errorf("tap %s: %w", name, err)
	}
	if _, ok := l.(*netlink.Tuntap); !ok {
		return fmt.Errorf("%s is a %s, not a tap", name, l.Type())
	}
	if err := probeTap(name, queues); errors.Is(err, unix.EINVAL) {
		// Adopted with the other multi-queue flag (another --tap-queues
		// before a restart): cloud-hypervisor could not open it.
		if err := netlink.LinkDel(l); err != nil {
			return fmt.Errorf("tap %s: replacing it: %w", name, err)
		}
		return Netlink{}.EnsureTap(name, vni, mtu, queues)
	}
	br, err := netlink.LinkByName(BridgeName(vni))
	if err != nil {
		return fmt.Errorf("tap %s: bridge %s: %w", name, BridgeName(vni), err)
	}
	if err := setMTU(l, mtu); err != nil {
		return fmt.Errorf("tap %s: mtu: %w", name, err)
	}
	if l.Attrs().MasterIndex != br.Attrs().Index {
		if err := netlink.LinkSetMaster(l, br); err != nil {
			return fmt.Errorf("tap %s: master %s: %w", name, br.Attrs().Name, err)
		}
	}
	return netlink.LinkSetUp(l)
}

func (Netlink) DeleteTap(name string) error { return deleteLink(name) }

func (Netlink) VNIs() ([]uint32, error) {
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}
	var out []uint32
	for _, l := range links {
		if vni, ok := vniOf(l.Attrs().Name); ok && l.Type() == "vxlan" {
			out = append(out, vni)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (Netlink) Taps() ([]string, error) {
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}
	var out []string
	for _, l := range links {
		if _, ok := l.(*netlink.Tuntap); ok && strings.HasPrefix(l.Attrs().Name, TapPrefix) {
			out = append(out, l.Attrs().Name)
		}
	}
	slices.Sort(out)
	return out, nil
}

var zeroMAC = net.HardwareAddr{0, 0, 0, 0, 0, 0}

// ReadFDB reads the VXLAN device's FDB: its self entries with a dst
// (all-zero: flood; any other MAC: unicast), and the bridge's neighbour
// entries in state NOARP (the agent's; learned ones are left alone). The
// bridge's static master entries on the VXLAN port follow the unicast
// ones; WriteFDB keeps them so.
func (Netlink) ReadFDB(vni uint32) (FDB, error) {
	vx, br, err := devices(vni)
	if err != nil {
		return FDB{}, err
	}
	fdb := FDB{Unicast: map[string]string{}, Neigh: map[string]string{}}
	entries, err := netlink.NeighList(vx.Attrs().Index, unix.AF_BRIDGE)
	if err != nil {
		return FDB{}, err
	}
	for _, e := range entries {
		if e.Flags&netlink.NTF_SELF == 0 || e.IP == nil {
			continue
		}
		if e.HardwareAddr.String() == zeroMAC.String() {
			fdb.Flood = append(fdb.Flood, e.IP.String())
		} else {
			fdb.Unicast[e.HardwareAddr.String()] = e.IP.String()
		}
	}
	slices.Sort(fdb.Flood)
	neighs, err := netlink.NeighList(br.Attrs().Index, unix.AF_INET)
	if err != nil {
		return FDB{}, err
	}
	for _, n := range neighs {
		if n.State&netlink.NUD_NOARP != 0 && n.HardwareAddr != nil {
			fdb.Neigh[n.IP.String()] = n.HardwareAddr.String()
		}
	}
	return fdb, nil
}

func devices(vni uint32) (vx, br netlink.Link, err error) {
	if vx, err = netlink.LinkByName(VXLANName(vni)); err != nil {
		return nil, nil, fmt.Errorf("vxlan %s: %w", VXLANName(vni), err)
	}
	if br, err = netlink.LinkByName(BridgeName(vni)); err != nil {
		return nil, nil, fmt.Errorf("bridge %s: %w", BridgeName(vni), err)
	}
	return vx, br, nil
}

// WriteFDB adds what want has and have lacks, and deletes what have has and
// want lacks: flood entries are appended, unicast entries replaced (a self
// entry with dst, and a static master entry on the VXLAN port), neighbour
// entries replaced in state NOARP.
func (Netlink) WriteFDB(vni uint32, have, want FDB) error {
	vx, br, err := devices(vni)
	if err != nil {
		return err
	}
	idx := vx.Attrs().Index
	self := func(mac net.HardwareAddr, dst string) *netlink.Neigh {
		return &netlink.Neigh{LinkIndex: idx, Family: unix.AF_BRIDGE, Flags: netlink.NTF_SELF,
			State: netlink.NUD_PERMANENT | netlink.NUD_NOARP, IP: net.ParseIP(dst), HardwareAddr: mac}
	}
	master := func(mac net.HardwareAddr) *netlink.Neigh {
		return &netlink.Neigh{LinkIndex: idx, Family: unix.AF_BRIDGE, Flags: netlink.NTF_MASTER, State: netlink.NUD_NOARP, HardwareAddr: mac}
	}
	var errs []error
	for _, dst := range want.Flood {
		if !slices.Contains(have.Flood, dst) {
			errs = append(errs, netlink.NeighAppend(self(zeroMAC, dst)))
		}
	}
	for _, dst := range have.Flood {
		if !slices.Contains(want.Flood, dst) {
			errs = append(errs, ignoreMissing(netlink.NeighDel(self(zeroMAC, dst))))
		}
	}
	for _, m := range slices.Sorted(maps.Keys(want.Unicast)) {
		if have.Unicast[m] == want.Unicast[m] {
			continue
		}
		mac, _ := net.ParseMAC(m)
		errs = append(errs, netlink.NeighSet(self(mac, want.Unicast[m])), netlink.NeighSet(master(mac)))
	}
	for m, dst := range have.Unicast {
		if _, ok := want.Unicast[m]; ok {
			continue
		}
		mac, _ := net.ParseMAC(m)
		errs = append(errs, ignoreMissing(netlink.NeighDel(self(mac, dst))), ignoreMissing(netlink.NeighDel(master(mac))))
	}
	for ip, m := range want.Neigh {
		if have.Neigh[ip] == m {
			continue
		}
		mac, _ := net.ParseMAC(m)
		errs = append(errs, netlink.NeighSet(&netlink.Neigh{LinkIndex: br.Attrs().Index, Family: unix.AF_INET, State: netlink.NUD_NOARP, IP: net.ParseIP(ip), HardwareAddr: mac}))
	}
	for ip := range have.Neigh {
		if _, ok := want.Neigh[ip]; !ok {
			errs = append(errs, ignoreMissing(netlink.NeighDel(&netlink.Neigh{LinkIndex: br.Attrs().Index, Family: unix.AF_INET, IP: net.ParseIP(ip)})))
		}
	}
	return errors.Join(errs...)
}

func ignoreMissing(err error) error {
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}

// probeTap opens one queue of the tap with the flags cloud-hypervisor
// uses for queues, and closes it: EINVAL means the tap's multi-queue flag
// differs; EBUSY, a single-queue tap a VM holds, says nothing.
func probeTap(name string, queues int) error {
	flags := uint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
	if queues > 1 {
		flags |= unix.IFF_MULTI_QUEUE
	}
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	ifr, err := unix.NewIfreq(name)
	if err != nil {
		return err
	}
	ifr.SetUint16(flags)
	return unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr)
}
