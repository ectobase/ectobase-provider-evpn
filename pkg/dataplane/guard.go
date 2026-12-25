// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netlink/nl"
	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"
)

// Mark is the ifalias of every device the agent makes: VNIs and Taps list,
// and the agent sweeps, only devices that carry it. On a bridge the network that
// it was made for follows (bridgeMark).
const Mark = "ectobase-evpn"

// Guard is what a tap lets its guest send: frames from the guest's MAC
// only, IPv4 from its address, ARP for its address (or a probe), nothing to
// or about the DHCP server (its server reads those before the guard) and no
// DHCP replies (from port 67, or to port 68 from any port). Everything else
// (other ethertypes, IPv6 included, and VLAN-tagged frames) is dropped.
type Guard struct {
	MAC net.HardwareAddr
	IP  netip.Addr
	// ServerMAC and ServerIP are the VNI's DHCP server's (dhcpd.Lease).
	ServerMAC net.HardwareAddr
	ServerIP  netip.Addr
}

func (g Guard) validate() error {
	if len(g.MAC) != 6 || len(g.ServerMAC) != 6 || !g.IP.Is4() || !g.ServerIP.Is4() {
		return fmt.Errorf("a guard needs the guest's and the server's MAC and IPv4 address: %+v", g)
	}
	return nil
}

// program is g's classic BPF program, run by cls_bpf on the tap's ingress
// with the frame from its Ethernet header: 0 lets the frame pass, anything
// else matches the filter, whose action drops it.
func (g Guard) program() ([]bpf.RawInstruction, error) {
	be := binary.BigEndian
	macHi, macLo := be.Uint32(g.MAC[0:4]), uint32(be.Uint16(g.MAC[4:6]))
	srvHi, srvLo := be.Uint32(g.ServerMAC[0:4]), uint32(be.Uint16(g.ServerMAC[4:6]))
	ip4, srv4 := g.IP.As4(), g.ServerIP.As4()
	ip, srv := be.Uint32(ip4[:]), be.Uint32(srv4[:])
	return assemble([]step{
		// A VLAN tag (the kernel moved it out of the frame): drop.
		{ins: bpf.LoadExtension{Num: bpf.ExtVLANTagPresent}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: 0}, yes: "drop"},
		// The source MAC must be the guest's.
		{ins: bpf.LoadAbsolute{Off: 6, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: macHi}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 10, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: macLo}, yes: "drop"},
		// Frames to the DHCP server's MAC were read by the server: drop.
		{ins: bpf.LoadAbsolute{Off: 0, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: srvHi}, yes: "type"},
		{ins: bpf.LoadAbsolute{Off: 4, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: srvLo}, yes: "drop"},
		{label: "type", ins: bpf.LoadAbsolute{Off: 12, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.ETH_P_ARP}, yes: "arp"},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: unix.ETH_P_IP}, yes: "drop"},
		// IPv4: from the guest's address only.
		{ins: bpf.LoadAbsolute{Off: 26, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: ip}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 23, Size: 1}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: unix.IPPROTO_UDP}, yes: "pass"},
		// A later fragment has no UDP header.
		{ins: bpf.LoadAbsolute{Off: 20, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpBitsSet, Val: 0x1fff}, yes: "pass"},
		{ins: bpf.LoadMemShift{Off: 14}},
		// From port 67: a DHCP server's reply; to port 67: for the server,
		// which read it; to port 68: a DHCP reply, whatever its source
		// port (a client never sends to another client's port).
		{ins: bpf.LoadIndirect{Off: 14, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: 67}, yes: "drop"},
		{ins: bpf.LoadIndirect{Off: 16, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: 67}, yes: "drop"},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: 68}, yes: "drop"},
		{ins: bpf.RetConstant{Val: 0}},
		// ARP: the sender's MAC must be the guest's, the sender's address
		// the guest's or none (a probe); a question for the server's
		// address was answered by the server.
		{label: "arp", ins: bpf.LoadAbsolute{Off: 22, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: macHi}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 26, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: macLo}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 28, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: ip}, yes: "target"},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: 0}, yes: "drop"},
		{label: "target", ins: bpf.LoadAbsolute{Off: 38, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: srv}, yes: "drop"},
		{label: "pass", ins: bpf.RetConstant{Val: 0}},
		{label: "drop", ins: bpf.RetConstant{Val: 0xffffffff}},
	})
}

// step is an instruction of a program, maybe labelled; a JumpIf's yes is
// the label it jumps to when its condition holds (else it goes on).
type step struct {
	label string
	ins   bpf.Instruction
	yes   string
}

// assemble resolves the steps' labels and assembles them.
func assemble(steps []step) ([]bpf.RawInstruction, error) {
	at := map[string]int{}
	for i, s := range steps {
		if s.label != "" {
			at[s.label] = i
		}
	}
	prog := make([]bpf.Instruction, len(steps))
	for i, s := range steps {
		prog[i] = s.ins
		if s.yes == "" {
			continue
		}
		j, ok := s.ins.(bpf.JumpIf)
		to, known := at[s.yes]
		if !ok || !known || to <= i {
			return nil, fmt.Errorf("bpf step %d: a forward jump to a known label, not %q", i, s.yes)
		}
		j.SkipTrue = uint8(to - i - 1)
		prog[i] = j
	}
	return bpf.Assemble(prog)
}

// ensureClsact gives the link a clsact qdisc, for ingress filters.
func ensureClsact(l netlink.Link) error {
	return netlink.QdiscReplace(&netlink.GenericQdisc{
		QdiscAttrs: netlink.QdiscAttrs{LinkIndex: l.Attrs().Index, Handle: netlink.MakeHandle(0xffff, 0), Parent: netlink.HANDLE_CLSACT},
		QdiscType:  "clsact",
	})
}

var dropAction = []netlink.Action{&netlink.GenericAction{ActionAttrs: netlink.ActionAttrs{Action: netlink.TC_ACT_SHOT}}}

// dropIngress drops every frame the link receives, at its tc ingress: a
// bridge's ingress sees only what the bridge delivers to the host's own
// stack, never what it forwards.
func dropIngress(l netlink.Link) error {
	prog, err := bpf.Assemble([]bpf.Instruction{bpf.RetConstant{Val: 0xffffffff}})
	if err != nil {
		return err
	}
	return bpfIngress(l, prog)
}

// guardIngress installs g's program on the link's tc ingress.
func guardIngress(l netlink.Link, g Guard) error {
	if err := g.validate(); err != nil {
		return err
	}
	prog, err := g.program()
	if err != nil {
		return err
	}
	return bpfIngress(l, prog)
}

// bpfIngress installs a classic BPF program on the link's tc ingress, as
// cls_bpf with a drop action: a frame for which it returns other than 0
// is dropped. Classic BPF needs no eBPF privileges; the filter is replaced
// when it exists.
func bpfIngress(l netlink.Link, prog []bpf.RawInstruction) error {
	if err := ensureClsact(l); err != nil {
		return fmt.Errorf("clsact: %w", err)
	}
	ops := make([]byte, 0, 8*len(prog))
	for _, ins := range prog {
		ops = binary.NativeEndian.AppendUint16(ops, ins.Op)
		ops = append(ops, ins.Jt, ins.Jf)
		ops = binary.NativeEndian.AppendUint32(ops, ins.K)
	}
	req := nl.NewNetlinkRequest(unix.RTM_NEWTFILTER, unix.NLM_F_CREATE|unix.NLM_F_REPLACE|unix.NLM_F_ACK)
	req.AddData(&nl.TcMsg{
		Family: nl.FAMILY_ALL, Ifindex: int32(l.Attrs().Index), Handle: 1, Parent: netlink.HANDLE_MIN_INGRESS,
		Info: netlink.MakeHandle(1, nl.Swap16(unix.ETH_P_ALL)),
	})
	req.AddData(nl.NewRtAttr(nl.TCA_KIND, nl.ZeroTerminated("bpf")))
	opts := nl.NewRtAttr(nl.TCA_OPTIONS, nil)
	opts.AddRtAttr(nl.TCA_BPF_OPS_LEN, nl.Uint16Attr(uint16(len(prog))))
	opts.AddRtAttr(nl.TCA_BPF_OPS, ops)
	opts.AddRtAttr(nl.TCA_BPF_NAME, nl.ZeroTerminated(Mark))
	if err := netlink.EncodeActions(opts.AddRtAttr(nl.TCA_BPF_ACT, nil), dropAction); err != nil {
		return err
	}
	req.AddData(opts)
	_, err := req.Execute(unix.NETLINK_ROUTE, 0)
	return err
}

// DefaultSysctlDir is where the network sysctls are: those of the
// namespace of the thread that opens them.
const DefaultSysctlDir = "/proc/sys/net"

// sysctl writes a network sysctl under dir (DefaultSysctlDir, or the same
// mounted elsewhere), such as "ipv6/conf/br-7/disable_ipv6".
func sysctl(dir, name, value string) error {
	return os.WriteFile(filepath.Join(dir, name), []byte(value), 0)
}

// isolate keeps a device out of the host's IP stack: no IPv6 on it (no
// link-local address, so no neighbour discovery, MLD or router
// solicitations into the tenant's L2). A bridge also has multicast
// snooping off (else it joins 224.0.0.106 and sends IGMP reports into the
// tenant's L2; without snooping it floods multicast like broadcast), answers no ARP for
// any address (arp_ignore 8), checks sources strictly (rp_filter 1), and
// drops unicast IPv4 in L2 broadcasts; its tc ingress drops everything
// (dropIngress) whatever the host's global settings (rp_filter is the
// maximum of the device's and "all", so a loose "all" wins). On a host
// without IPv6 (ipv6.disable=1) the ipv6 sysctls are missing: done.
func isolate(dir string, l netlink.Link, bridge bool) error {
	name := l.Attrs().Name
	settings := [][2]string{{"ipv6/conf/" + name + "/disable_ipv6", "1"}}
	if bridge {
		settings = append(settings,
			[2]string{"ipv4/conf/" + name + "/arp_ignore", "8"},
			[2]string{"ipv4/conf/" + name + "/rp_filter", "1"},
			[2]string{"ipv4/conf/" + name + "/drop_unicast_in_l2_multicast", "1"},
		)
	}
	var errs []error
	if bridge {
		if b, ok := l.(*netlink.Bridge); !ok || b.MulticastSnooping == nil || *b.MulticastSnooping {
			// Only the one attribute: BridgeSetMcastSnoop sends every
			// attribute read, which the kernel refuses.
			off := false
			set := &netlink.Bridge{LinkAttrs: netlink.NewLinkAttrs(), MulticastSnooping: &off}
			set.Index, set.Name = l.Attrs().Index, name
			if err := netlink.LinkModify(set); err != nil {
				errs = append(errs, fmt.Errorf("multicast snooping off: %w", err))
			}
		}
	}
	for _, s := range settings {
		err := sysctl(dir, s[0], s[1])
		if errors.Is(err, fs.ErrNotExist) && strings.HasPrefix(s[0], "ipv6/") {
			// No IPv6 on the host (ipv6.disable=1): the device has none.
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("sysctl %s: %w", s[0], err))
		}
	}
	return errors.Join(errs...)
}
