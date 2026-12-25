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
// in the network namespace's user namespace (root, or `unshare -rn`), and
// writes the devices' sysctls under SysctlDir.
type Netlink struct {
	// SysctlDir is the network sysctls' directory; "" is DefaultSysctlDir.
	// A container has the host's mounted elsewhere: it cannot have it
	// writable at /proc/sys/net.
	SysctlDir string
}

func (n Netlink) sysctlDir() string {
	if n.SysctlDir == "" {
		return DefaultSysctlDir
	}
	return n.SysctlDir
}

var _ Dataplane = Netlink{}

func notFound(err error) bool {
	var nf netlink.LinkNotFoundError
	return errors.As(err, &nf)
}

// bridgeMark is the ifalias of a bridge made for network. The kernel keeps it, so it
// is right after a restart of the agent too, also of one that lost its node.json.
func bridgeMark(network string) string { return strings.TrimSuffix(Mark+" "+network, " ") }

// networkOf returns the network that l's mark names, "" for none, and whether l is
// marked.
func networkOf(l netlink.Link) (network string, marked bool) {
	if l.Attrs().Alias == Mark {
		return "", true
	}
	return strings.CutPrefix(l.Attrs().Alias, Mark+" ")
}

func marked(l netlink.Link) bool { _, ok := networkOf(l); return ok }

// change is one named change of a device.
type change struct {
	what string
	do   func() error
}

func apply(steps []change) error {
	for _, s := range steps {
		if err := s.do(); err != nil {
			return fmt.Errorf("%s: %w", s.what, err)
		}
	}
	return nil
}

// vxlanFits reports whether an adopted VXLAN device is the one EnsureVNI
// makes, but for its learning, which changes in place (checkSources).
func vxlanFits(l netlink.Link, vni uint32, local netip.Addr) bool {
	v, ok := l.(*netlink.Vxlan)
	return ok && v.VxlanId == int(vni) && v.SrcAddr.Equal(local.AsSlice()) && v.Port == VXLANPort
}

// ensureLink returns the link named name, made by add when it is missing.
func ensureLink(name, kind string, add func() error) (netlink.Link, error) {
	l, err := netlink.LinkByName(name)
	if notFound(err) {
		if err = add(); err == nil {
			l, err = netlink.LinkByName(name)
		}
	}
	if err != nil {
		return nil, err
	}
	if l.Type() != kind {
		return nil, fmt.Errorf("%s is a %s, not a %s", name, l.Type(), kind)
	}
	return l, nil
}

func (n Netlink) EnsureVNI(vni uint32, network string, local netip.Addr, mtu uint32) error {
	bn, vn := BridgeName(vni), VXLANName(vni)
	br, err := ensureLink(bn, "bridge", func() error {
		off := false
		if err := netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: bn, MTU: int(mtu)}, MulticastSnooping: &off}); err != nil {
			return err
		}
		// Marked at once: if the VXLAN device cannot be made, or the agent
		// ends here, the bridge is still known as the agent's.
		br, err := netlink.LinkByName(bn)
		if err != nil {
			return err
		}
		return setAlias(br, bridgeMark(network))
	})
	if err != nil {
		return fmt.Errorf("bridge %s: %w", bn, err)
	}
	if of, ok := networkOf(br); ok && of != network {
		return fmt.Errorf("bridge %s was made for network %q, not for %q", bn, of, network)
	}
	made := false
	addVX := func() error {
		made = true
		return netlink.LinkAdd(&netlink.Vxlan{
			LinkAttrs: netlink.LinkAttrs{Name: vn, MTU: int(mtu)},
			VxlanId:   int(vni), SrcAddr: net.IP(local.AsSlice()), Port: VXLANPort, Learning: true,
		})
	}
	vx, err := ensureLink(vn, "vxlan", addVX)
	if err == nil && !vxlanFits(vx, vni, local) {
		// Adopted with another id, source or port: made again (its FDB goes
		// with it; the next reconcile writes it).
		if err = netlink.LinkDel(vx); err == nil {
			vx, err = ensureLink(vn, "vxlan", addVX)
		}
	}
	if err != nil {
		return fmt.Errorf("vxlan %s: %w", vn, err)
	}
	return apply([]change{
		{"marking " + bn, func() error { return setAlias(br, bridgeMark(network)) }},
		{"marking " + vn, func() error { return setAlias(vx, Mark) }},
		{"isolating " + bn, func() error { return isolate(n.sysctlDir(), br, true) }},
		{"isolating " + vn, func() error { return isolate(n.sysctlDir(), vx, false) }},
		{"dropping what " + bn + " delivers to the host", func() error { return dropIngress(br) }},
		{"mtu of " + bn, func() error { return setMTU(br, mtu) }},
		{"mtu of " + vn, func() error { return setMTU(vx, mtu) }},
		{"master of " + vn, func() error { return netlink.LinkSetMaster(vx, br) }},
		{"learning off on " + vn, func() error { return netlink.LinkSetLearning(vx, false) }},
		{"checking the sources of " + vn, func() error {
			if !made {
				// An adopted one may still lack entries of routed senders:
				// WriteFDB turns the check on once they are written.
				return nil
			}
			return checkSources(vx)
		}},
		{"unknown-unicast flooding off on " + vn, func() error { return netlink.LinkSetFlood(vx, false) }},
		{"neigh_suppress on " + vn, func() error { return netlink.LinkSetBrNeighSuppress(vx, true) }},
		{"up " + bn, func() error { return netlink.LinkSetUp(br) }},
		{"up " + vn, func() error { return netlink.LinkSetUp(vx) }},
		{"exempting " + bn + " from the host's conntrack and NAT", exemptBridges},
	})
}

func setAlias(l netlink.Link, alias string) error {
	if l.Attrs().Alias == alias {
		return nil
	}
	return netlink.LinkSetAlias(l, alias)
}

func (Netlink) NetworkOf(vni uint32) (network string, exists bool, err error) {
	l, err := netlink.LinkByName(BridgeName(vni))
	if notFound(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("bridge %s: %w", BridgeName(vni), err)
	}
	network, exists = networkOf(l)
	return network, exists, nil
}

func setMTU(l netlink.Link, mtu uint32) error {
	if l.Attrs().MTU == int(mtu) {
		return nil
	}
	return netlink.LinkSetMTU(l, int(mtu))
}

// DeleteVNI deletes the VNI's devices, then takes its bridge out of the
// agent's nftables table (which goes with the last of them).
func (Netlink) DeleteVNI(vni uint32) error {
	for _, name := range []string{VXLANName(vni), BridgeName(vni)} {
		if err := deleteLink(name); err != nil {
			return err
		}
	}
	return exemptBridges()
}

// deleteLink deletes the agent's link name: one it did not mark is left.
func deleteLink(name string) error {
	l, err := netlink.LinkByName(name)
	if notFound(err) {
		return nil
	}
	if err == nil && !marked(l) {
		return nil
	}
	if err == nil {
		err = netlink.LinkDel(l)
	}
	if err != nil && !notFound(err) {
		return fmt.Errorf("deleting %s: %w", name, err)
	}
	return nil
}

// EnsureTap creates the tap with the flags cloud-hypervisor opens it with
// (IFF_TAP|IFF_NO_PI|IFF_VNET_HDR, and IFF_MULTI_QUEUE with more than one
// queue pair): TUNSETIFF refuses a tap whose multi-queue flag differs. An
// adopted tap of the other multi-queue flag is made again, unless it is
// in use (a VM has queues of it open): then it stays as it is.
func (n Netlink) EnsureTap(t Tap) error {
	if !strings.HasPrefix(t.Name, TapPrefix) {
		return fmt.Errorf("tap %s: not an agent's tap (%s…)", t.Name, TapPrefix)
	}
	if err := t.Guard.validate(); err != nil {
		return fmt.Errorf("tap %s: %w", t.Name, err)
	}
	queues := max(t.Queues, 1)
	add := func() error {
		flags := netlink.TUNTAP_NO_PI | netlink.TUNTAP_VNET_HDR
		if queues > 1 {
			flags |= netlink.TUNTAP_MULTI_QUEUE
		}
		tap := &netlink.Tuntap{LinkAttrs: netlink.LinkAttrs{Name: t.Name, MTU: int(t.MTU)}, Mode: netlink.TUNTAP_MODE_TAP, Flags: flags, Queues: queues}
		err := netlink.LinkAdd(tap)
		for _, f := range tap.Fds {
			_ = f.Close()
		}
		return err
	}
	l, err := ensureLink(t.Name, "tuntap", add)
	if err == nil {
		tap, _ := l.(*netlink.Tuntap)
		if mq := tap.Flags&netlink.TUNTAP_MULTI_QUEUE != 0; mq != (queues > 1) && !inUse(tap) {
			// Adopted with the other multi-queue flag (another
			// --tap-queues before a restart): cloud-hypervisor could not
			// open it. Made again, once.
			if err = netlink.LinkDel(l); err == nil {
				l, err = ensureLink(t.Name, "tuntap", add)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("tap %s: %w", t.Name, err)
	}
	br, err := netlink.LinkByName(BridgeName(t.VNI))
	if err != nil {
		return fmt.Errorf("tap %s: bridge %s: %w", t.Name, BridgeName(t.VNI), err)
	}
	if err := apply([]change{
		{"marking", func() error { return setAlias(l, Mark) }},
		{"mtu", func() error { return setMTU(l, t.MTU) }},
	}); err != nil {
		return fmt.Errorf("tap %s: %w", t.Name, err)
	}
	if err := ensurePort(n.sysctlDir(), l, br, t.Guard); err != nil {
		return fmt.Errorf("tap %s: %w", t.Name, err)
	}
	return nil
}

// ensurePort makes l a guarded port of br, up: no IPv6 on it, the guard on
// its ingress, bridge learning off, and its guest's MAC a static, sticky
// entry on it unless the bridge has an entry for the MAC (the FDB's
// reconcile owns those).
func ensurePort(dir string, l, br netlink.Link, g Guard) error {
	return apply([]change{
		{"isolating", func() error { return isolate(dir, l, false) }},
		{"guard", func() error { return guardIngress(l, g) }},
		{"master " + br.Attrs().Name, func() error {
			if l.Attrs().MasterIndex == br.Attrs().Index {
				return nil
			}
			return netlink.LinkSetMaster(l, br)
		}},
		{"learning off", func() error { return netlink.LinkSetLearning(l, false) }},
		{"static entry of " + g.MAC.String(), func() error {
			if err := netlink.NeighAdd(portEntry(l.Attrs().Index, g.MAC)); err != nil && !errors.Is(err, unix.EEXIST) {
				return err
			}
			return nil
		}},
		{"up", func() error { return netlink.LinkSetUp(l) }},
	})
}

// portEntry is a static, sticky bridge entry of mac on the port.
func portEntry(port int, mac net.HardwareAddr) *netlink.Neigh {
	return &netlink.Neigh{LinkIndex: port, Family: unix.AF_BRIDGE, Flags: netlink.NTF_MASTER | netlink.NTF_STICKY, State: netlink.NUD_NOARP, HardwareAddr: mac}
}

func (Netlink) DeleteTap(name string) error { return deleteLink(name) }

func (Netlink) VNIs() ([]uint32, error) {
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}
	var out []uint32
	for _, l := range links {
		vni, ok := vniOf(l.Attrs().Name)
		if v, isVX := l.(*netlink.Vxlan); ok && isVX && v.VxlanId == int(vni) && marked(l) {
			out = append(out, vni)
		}
	}
	// A bridge may have lost its VXLAN device, or never got one.
	bridges, err := agentBridges()
	if err != nil {
		return nil, err
	}
	for _, b := range bridges {
		if vni, ok := vniOf("vx-" + strings.TrimPrefix(b, "br-")); ok {
			out = append(out, vni)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func (Netlink) Taps() ([]string, error) {
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}
	var out []string
	for _, l := range links {
		if _, ok := l.(*netlink.Tuntap); ok && strings.HasPrefix(l.Attrs().Name, TapPrefix) && marked(l) {
			out = append(out, l.Attrs().Name)
		}
	}
	slices.Sort(out)
	return out, nil
}

var zeroMAC = net.HardwareAddr{0, 0, 0, 0, 0, 0}

// ReadFDB reads the VXLAN device's FDB: its permanent self entries with a
// dst (all-zero: flood; any other MAC: unicast), not those it learned, which
// age out and are none of the agent's; whether it checks the sources
// (checkSources); the bridge's static, sticky entries on any of its ports
// (Ports); and the bridge's permanent neighbour entries (the agent's: the
// kernel's own are not permanent).
func (Netlink) ReadFDB(vni uint32) (FDB, error) {
	vx, br, err := devices(vni)
	if err != nil {
		return FDB{}, err
	}
	fdb := FDB{Unicast: map[string]string{}, Ports: map[string]string{}, Neigh: map[string]string{}}
	if fdb.Checked, err = sourcesChecked(vx); err != nil {
		return FDB{}, fmt.Errorf("%s's source check: %w", VXLANName(vni), err)
	}
	links, err := netlink.LinkList()
	if err != nil {
		return FDB{}, err
	}
	for _, port := range links {
		if port.Attrs().MasterIndex != br.Attrs().Index {
			continue
		}
		entries, err := netlink.NeighList(port.Attrs().Index, unix.AF_BRIDGE)
		if err != nil {
			return FDB{}, err
		}
		for _, e := range entries {
			switch {
			case e.Flags&netlink.NTF_SELF != 0:
				if port.Attrs().Index != vx.Attrs().Index || e.IP == nil || e.State&netlink.NUD_PERMANENT == 0 {
					continue
				}
				if e.HardwareAddr.String() == zeroMAC.String() {
					if !slices.Contains(fdb.Flood, e.IP.String()) {
						fdb.Flood = append(fdb.Flood, e.IP.String())
					}
				} else {
					fdb.Unicast[e.HardwareAddr.String()] = e.IP.String()
				}
			case e.MasterIndex == br.Attrs().Index && e.State == netlink.NUD_NOARP && e.Flags&netlink.NTF_STICKY != 0:
				fdb.Ports[e.HardwareAddr.String()] = port.Attrs().Name
			}
		}
	}
	slices.Sort(fdb.Flood)
	neighs, err := netlink.NeighList(br.Attrs().Index, unix.AF_INET)
	if err != nil {
		return FDB{}, err
	}
	for _, n := range neighs {
		if n.State&netlink.NUD_PERMANENT != 0 && n.HardwareAddr != nil {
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
// entry with dst), the bridge's entries replaced static and sticky on their
// port (which moves a MAC between ports), neighbour entries replaced
// permanent (the kernel collects NOARP ones).
//
// The order: a MAC gets its VTEP before the bridge's entry that leads to it,
// and loses it after, so the bridge never sends the VXLAN device a frame for a
// MAC it has no static entry of, which could follow a learned one. The
// sources are checked (checkSources) once every entry is written, so that
// turning it on under running guests drops no frame of a routed sender.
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
	portIndex := func(name string) (int, error) {
		l, err := netlink.LinkByName(name)
		if err != nil {
			return 0, err
		}
		if l.Attrs().MasterIndex != br.Attrs().Index {
			return 0, fmt.Errorf("%s is not a port of %s", name, br.Attrs().Name)
		}
		return l.Attrs().Index, nil
	}
	var errs []error
	unset := map[string]bool{} // MACs whose VTEP could not be written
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
		if have.Unicast[m] != want.Unicast[m] {
			mac, _ := net.ParseMAC(m)
			if err := netlink.NeighSet(self(mac, want.Unicast[m])); err != nil {
				errs = append(errs, err)
				unset[m] = true
			}
		}
	}
	for _, m := range slices.Sorted(maps.Keys(want.Ports)) {
		if have.Ports[m] == want.Ports[m] || unset[m] {
			continue
		}
		mac, _ := net.ParseMAC(m)
		port, err := portIndex(want.Ports[m])
		if err == nil {
			err = netlink.NeighSet(portEntry(port, mac))
		}
		errs = append(errs, err)
	}
	for m, name := range have.Ports {
		if _, ok := want.Ports[m]; ok {
			continue
		}
		mac, _ := net.ParseMAC(m)
		if port, err := portIndex(name); err == nil {
			errs = append(errs, ignoreMissing(netlink.NeighDel(&netlink.Neigh{LinkIndex: port, Family: unix.AF_BRIDGE, Flags: netlink.NTF_MASTER, HardwareAddr: mac})))
		}
	}
	for m, dst := range have.Unicast {
		if _, ok := want.Unicast[m]; !ok {
			mac, _ := net.ParseMAC(m)
			errs = append(errs, ignoreMissing(netlink.NeighDel(self(mac, dst))))
		}
	}
	for ip, m := range want.Neigh {
		if have.Neigh[ip] == m {
			continue
		}
		mac, _ := net.ParseMAC(m)
		errs = append(errs, netlink.NeighSet(&netlink.Neigh{LinkIndex: br.Attrs().Index, Family: unix.AF_INET, State: netlink.NUD_PERMANENT, IP: net.ParseIP(ip), HardwareAddr: mac}))
	}
	for ip := range have.Neigh {
		if _, ok := want.Neigh[ip]; !ok {
			errs = append(errs, ignoreMissing(netlink.NeighDel(&netlink.Neigh{LinkIndex: br.Attrs().Index, Family: unix.AF_INET, IP: net.ParseIP(ip)})))
		}
	}
	if err := errors.Join(errs...); err != nil || have.Checked || !want.Checked {
		return err
	}
	return checkSources(vx)
}

func ignoreMissing(err error) error {
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}

// inUse reports whether someone (a VM) has queues of the tap open. The
// kernel reports the queues of a multi-queue tap; a single-queue tap is
// opened once, and refuses a second open (EBUSY) while it is open, so it
// is probed: the probe of a tap no one has open attaches and detaches at
// once, and a multi-queue tap is never probed (a probe would attach a
// queue to a running VM's tap).
func inUse(tap *netlink.Tuntap) bool {
	if tap.Flags&netlink.TUNTAP_MULTI_QUEUE != 0 {
		return tap.Queues+tap.DisabledQueues > 0
	}
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return true // cannot tell: leave it
	}
	defer func() { _ = unix.Close(fd) }()
	ifr, err := unix.NewIfreq(tap.Name)
	if err != nil {
		return true
	}
	ifr.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR)
	return errors.Is(unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr), unix.EBUSY)
}

// TapInUse reports whether a VM has queues of the tap open (inUse), and
// the VNI of the bridge it is a port of.
func (Netlink) TapInUse(name string) (uint32, bool, error) {
	l, err := netlink.LinkByName(name)
	if notFound(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	tap, ok := l.(*netlink.Tuntap)
	if !ok {
		return 0, false, fmt.Errorf("%s is not a tap", name)
	}
	var vni uint32
	if idx := l.Attrs().MasterIndex; idx > 0 {
		br, err := netlink.LinkByIndex(idx)
		if err != nil {
			return 0, false, fmt.Errorf("the bridge of %s: %w", name, err)
		}
		if s, ok := strings.CutPrefix(br.Attrs().Name, "br-"); ok {
			vni, _ = vniOf("vx-" + s)
		}
	}
	return vni, inUse(tap), nil
}
