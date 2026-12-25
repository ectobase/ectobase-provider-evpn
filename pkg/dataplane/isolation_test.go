// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/netip"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/insomniacslk/dhcp/dhcpv4"
	"github.com/insomniacslk/dhcp/dhcpv4/nclient4"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

func htons(v uint16) uint16 { return v<<8 | v>>8 }

// capture opens a packet socket on ifname in pid's namespace that reads
// what the interface receives.
func capture(t *testing.T, pid int, ifname string) int {
	t.Helper()
	var fd int
	in(t, pid, func() {
		var err error
		fd, err = unix.Socket(unix.AF_PACKET, unix.SOCK_RAW, int(htons(unix.ETH_P_ALL)))
		must(t, err)
		ifi, err := net.InterfaceByName(ifname)
		must(t, err)
		must(t, unix.Bind(fd, &unix.SockaddrLinklayer{Protocol: htons(unix.ETH_P_ALL), Ifindex: ifi.Index}))
		must(t, unix.SetsockoptInt(fd, unix.SOL_PACKET, unix.PACKET_IGNORE_OUTGOING, 1))
		must(t, unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Usec: 50000}))
	})
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}

// frames reads what fd receives for d.
func frames(fd int, d time.Duration) [][]byte {
	var out [][]byte
	buf := make([]byte, 65536)
	for end := time.Now().Add(d); time.Now().Before(end); {
		if n, _, err := unix.Recvfrom(fd, buf, 0); err == nil {
			out = append(out, append([]byte(nil), buf[:n]...))
		}
	}
	return out
}

type guest struct {
	pid     int
	mac, ip string
	port    string // its veth on the bridge
}

func (g *guest) guard() Guard {
	m, _ := net.ParseMAC(g.mac)
	return Guard{MAC: m, IP: netip.MustParseAddr(g.ip), ServerMAC: serverMAC, ServerIP: netip.MustParseAddr("10.1.0.1")}
}

var serverMAC = net.HardwareAddr{0x0a, 0xec, 0, 0, 0, 100}

// addGuest puts a guest behind a veth port of br-<vni> in host; guarded,
// it is set up as EnsureTap sets up a tap, else only enslaved and up.
func addGuest(t *testing.T, host int, vni uint32, port, mac, ip string, guarded bool) *guest {
	t.Helper()
	return addGuestOn(t, host, BridgeName(vni), port, mac, ip, guarded)
}

// addGuestOn is addGuest on any bridge of host.
func addGuestOn(t *testing.T, host int, bridge, port, mac, ip string, guarded bool) *guest {
	t.Helper()
	g := &guest{pid: netnsProc(t), mac: mac, ip: ip, port: port}
	in(t, host, func() {
		must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: port, MTU: 1450}, PeerName: "eth0"}))
		e, _ := netlink.LinkByName("eth0")
		must(t, netlink.LinkSetNsPid(e, g.pid))
	})
	for _, c := range [][]string{{"ip", "link", "set", "eth0", "address", mac}, {"ip", "addr", "add", ip + "/24", "dev", "eth0"}, {"ip", "link", "set", "eth0", "up"}} {
		if out, err := run(t, g.pid, c...); err != nil {
			t.Fatalf("%v: %v: %s", c, err, out)
		}
	}
	in(t, host, func() {
		l, _ := netlink.LinkByName(port)
		br, err := netlink.LinkByName(bridge)
		must(t, err)
		if guarded {
			must(t, ensurePort(DefaultSysctlDir, l, br, g.guard()))
			return
		}
		must(t, netlink.LinkSetMaster(l, br))
		must(t, netlink.LinkSetUp(l))
	})
	return g
}

// TestGuestCannotReachTheHost: a guest gets nothing of the host's IP stack
// through its bridge, even where the host's own settings would allow it
// (rp_filter 0, the kernel's default): the VNI's devices and the guest's
// port carry no IPv6 address and send nothing into the tenant's L2; the
// host answers no ARP for its own address and takes no datagram for it,
// not even in an L2 broadcast.
func TestGuestCannotReachTheHost(t *testing.T) {
	userns.Require(t)
	host := netnsProc(t)
	in(t, host, func() {
		lo, _ := netlink.LinkByName("lo")
		must(t, netlink.LinkSetUp(lo))
		must(t, netlink.LinkAdd(&netlink.Dummy{LinkAttrs: netlink.LinkAttrs{Name: "uplink"}}))
		u, _ := netlink.LinkByName("uplink")
		must(t, netlink.AddrAdd(u, &netlink.Addr{IPNet: &net.IPNet{IP: net.IPv4(192, 0, 2, 1), Mask: net.CIDRMask(24, 32)}}))
		must(t, netlink.LinkSetUp(u))
		must(t, netlink.RouteAdd(&netlink.Route{LinkIndex: u.Attrs().Index, Gw: net.IPv4(192, 0, 2, 254)}))
		for _, c := range []string{"all", "default"} {
			must(t, sysctl(DefaultSysctlDir, "ipv4/conf/"+c+"/rp_filter", "0"))
		}
	})
	g := &guest{pid: netnsProc(t), mac: "02:ec:00:00:00:05", ip: "10.1.0.5", port: "g"}
	in(t, host, func() {
		must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: g.port, MTU: 1450}, PeerName: "eth0"}))
		e, _ := netlink.LinkByName("eth0")
		must(t, netlink.LinkSetNsPid(e, g.pid))
	})
	for _, c := range [][]string{{"ip", "link", "set", "eth0", "address", g.mac}, {"ip", "addr", "add", g.ip + "/24", "dev", "eth0"}, {"ip", "link", "set", "eth0", "up"}} {
		if out, err := run(t, g.pid, c...); err != nil {
			t.Fatalf("%v: %v: %s", c, err, out)
		}
	}
	fd := capture(t, g.pid, "eth0")
	in(t, host, func() {
		must(t, Netlink{}.EnsureVNI(100, "", netip.MustParseAddr("192.0.2.1"), 1450))
		l, _ := netlink.LinkByName(g.port)
		br, _ := netlink.LinkByName(BridgeName(100))
		must(t, ensurePort(DefaultSysctlDir, l, br, g.guard()))
	})
	var foreign []string
	for _, f := range frames(fd, 4*time.Second) {
		if len(f) >= 14 && net.HardwareAddr(f[6:12]).String() != g.mac {
			foreign = append(foreign, fmt.Sprintf("%s ethertype %#04x", net.HardwareAddr(f[6:12]), binary.BigEndian.Uint16(f[12:14])))
		}
	}
	if len(foreign) > 0 {
		t.Errorf("the host sent %d frames into the tenant's L2: %v", len(foreign), foreign)
	}
	in(t, host, func() {
		for _, n := range []string{"br-100", "vx-100", g.port} {
			l, _ := netlink.LinkByName(n)
			if addrs, _ := netlink.AddrList(l, netlink.FAMILY_V6); len(addrs) > 0 {
				t.Errorf("%s has IPv6 addresses: %v", n, addrs)
			}
		}
	})
	var lfd int
	in(t, host, func() {
		var err error
		lfd, err = unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
		must(t, err)
		must(t, unix.Bind(lfd, &unix.SockaddrInet4{Port: 9999, Addr: [4]byte{192, 0, 2, 1}}))
		must(t, unix.SetsockoptTimeval(lfd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Usec: 100000}))
	})
	defer func() { _ = unix.Close(lfd) }()
	send := func() {
		in(t, g.pid, func() {
			s, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
			must(t, err)
			defer func() { _ = unix.Close(s) }()
			for range 8 {
				_ = unix.Sendto(s, []byte("hello"), 0, &unix.SockaddrInet4{Port: 9999, Addr: [4]byte{192, 0, 2, 1}})
				time.Sleep(150 * time.Millisecond)
			}
		})
	}
	received := func() bool {
		buf := make([]byte, 100)
		_, _, err := unix.Recvfrom(lfd, buf, 0)
		return err == nil
	}
	if out, err := run(t, g.pid, "ip", "route", "add", "192.0.2.1/32", "dev", "eth0"); err != nil {
		t.Fatal(out)
	}
	send()
	if received() {
		t.Error("the host took a guest's UDP datagram for its own address")
	}
	if out, _ := run(t, g.pid, "ip", "neigh", "show", "192.0.2.1"); !strings.Contains(out, "FAILED") && !strings.Contains(out, "INCOMPLETE") && out != "" {
		t.Errorf("the host answered ARP for its own address: %s", out)
	}
	// Without ARP: an L2 broadcast that the bridge delivers to the host.
	if out, err := run(t, g.pid, "ip", "neigh", "replace", "192.0.2.1", "lladdr", "ff:ff:ff:ff:ff:ff", "dev", "eth0", "nud", "permanent"); err != nil {
		t.Fatal(out)
	}
	send()
	if received() {
		t.Error("the host took a guest's UDP datagram for its own address, sent in an L2 broadcast")
	}
	// The bridge's tc drop alone: with the bridge's rp_filter loose too
	// (the host's own settings would take a datagram from the guest's
	// subnet), a datagram sent to the bridge's MAC reaches the host's
	// stack only through the bridge's ingress, which drops it.
	var brMAC string
	in(t, host, func() {
		must(t, sysctl(DefaultSysctlDir, "ipv4/conf/br-100/rp_filter", "0"))
		br, err := netlink.LinkByName("br-100")
		must(t, err)
		brMAC = br.Attrs().HardwareAddr.String()
	})
	if out, err := run(t, g.pid, "ip", "neigh", "replace", "192.0.2.1", "lladdr", brMAC, "dev", "eth0", "nud", "permanent"); err != nil {
		t.Fatal(out)
	}
	send()
	if received() {
		t.Error("the host took a guest's UDP datagram for its own address, sent to the bridge's MAC with the bridge's rp_filter 0")
	}
}

// intercepted counts the IPv4 frames for ip that x receives while v pings
// ip.
func intercepted(t *testing.T, v, x *guest, ip string) int {
	fd := capture(t, x.pid, "eth0")
	_, _ = run(t, v.pid, "ping", "-c", "3", "-i", "0.2", "-W", "1", ip)
	n := 0
	want := net.ParseIP(ip).To4()
	for _, f := range frames(fd, 300*time.Millisecond) {
		if len(f) >= 34 && binary.BigEndian.Uint16(f[12:14]) == unix.ETH_P_IP && net.IP(f[30:34]).Equal(want) {
			n++
		}
	}
	return n
}

// TestGuestCannotHijack: on host A guests v and x, on host B guest r. x
// announces r's address by ARP, then sends with r's MAC: neither takes v's
// traffic for r, which still arrives.
func TestGuestCannotHijack(t *testing.T) {
	userns.Require(t)
	a, b := netnsProc(t), netnsProc(t)
	vteps := []netip.Addr{netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")}
	must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "u0"}, PeerName: "u1"}))
	for i, h := range []int{a, b} {
		u, _ := netlink.LinkByName("u" + strconv.Itoa(i))
		must(t, netlink.LinkSetNsPid(u, h))
		in(t, h, func() {
			u, _ := netlink.LinkByName("u" + strconv.Itoa(i))
			must(t, netlink.AddrAdd(u, &netlink.Addr{IPNet: &net.IPNet{IP: vteps[i].AsSlice(), Mask: net.CIDRMask(24, 32)}}))
			must(t, netlink.LinkSetUp(u))
			must(t, Netlink{}.EnsureVNI(100, "", vteps[i], 1450))
		})
	}
	v := addGuest(t, a, 100, "gv", "02:ec:00:00:00:05", "10.1.0.5", true)
	x := addGuest(t, a, 100, "gx", "02:ec:00:00:00:06", "10.1.0.6", true)
	r := addGuest(t, b, 100, "gr", "02:ec:00:00:00:07", "10.1.0.7", true)
	route := func(node netip.Addr, g *guest) routes.Route {
		return routes.Route{Kind: routes.MACIP, VNI: 100, Node: node.String(), MAC: g.mac, IP: g.ip, LocalPref: routes.PrefActive, Epoch: 1}
	}
	rs := []routes.Route{route(vteps[0], v), route(vteps[0], x), route(vteps[1], r),
		{Kind: routes.IMET, VNI: 100, Node: vteps[0].String()}, {Kind: routes.IMET, VNI: 100, Node: vteps[1].String()}}
	for i, h := range []int{a, b} {
		in(t, h, func() {
			var ls []Local
			for _, g := range []*guest{v, x, r} {
				if (i == 0) == (g != r) {
					ls = append(ls, Local{MAC: g.mac, Tap: g.port, Active: true, Epoch: 1})
				}
			}
			want := Desired(vteps[i], map[uint32][]Local{100: ls}, rs)[100]
			have, err := Netlink{}.ReadFDB(100)
			must(t, err)
			must(t, Netlink{}.WriteFDB(100, have, want))
		})
	}
	if out, err := run(t, v.pid, "ping", "-c", "2", "-i", "0.2", "-W", "1", r.ip); err != nil {
		t.Fatalf("before any attack: %v: %s", err, out)
	}
	// ARP: x announces r's address.
	if out, err := run(t, x.pid, "ip", "addr", "add", r.ip+"/32", "dev", "eth0"); err != nil {
		t.Fatal(out)
	}
	_, _ = run(t, x.pid, "arping", "-U", "-c", "2", "-I", "eth0", "-s", r.ip, r.ip)
	_, _ = run(t, x.pid, "ip", "addr", "del", r.ip+"/32", "dev", "eth0")
	if n := intercepted(t, v, x, r.ip); n > 0 {
		nb, _ := run(t, v.pid, "ip", "neigh")
		t.Errorf("after x announced %s by ARP, x received %d of v's frames for r; v's neighbours: %s", r.ip, n, nb)
	}
	// MAC: x sends with r's MAC (and v's).
	if out, err := run(t, v.pid, "ip", "neigh", "replace", r.ip, "lladdr", r.mac, "dev", "eth0", "nud", "reachable"); err != nil {
		t.Fatal(out)
	}
	for _, m := range []string{r.mac, v.mac} {
		if out, err := run(t, x.pid, "ip", "link", "set", "eth0", "address", m); err != nil {
			t.Fatal(out)
		}
		_, _ = run(t, x.pid, "ping", "-c", "2", "-i", "0.2", "-W", "1", "10.1.0.9")
	}
	if out, err := run(t, x.pid, "ip", "link", "set", "eth0", "address", r.mac); err != nil {
		t.Fatal(out)
	}
	if n := intercepted(t, v, x, r.ip); n > 0 {
		var fdb string
		in(t, a, func() { fdb, _ = runOut("bridge", "fdb", "show", "br", "br-100") })
		t.Errorf("after x sent with r's MAC, x received %d of v's frames for r\nhost A's bridge: %s", n, fdb)
	}
	if out, err := run(t, v.pid, "ping", "-c", "2", "-i", "0.2", "-W", "1", r.ip); err != nil {
		t.Errorf("after the attacks v does not reach r: %v: %s", err, out)
	}
	if out, err := run(t, r.pid, "ping", "-c", "2", "-i", "0.2", "-W", "1", v.ip); err != nil {
		t.Errorf("after the attacks r does not reach v: %v: %s", err, out)
	}
}

func runOut(name string, args ...string) (string, error) {
	out, err := exec.Command(name, args...).CombinedOutput()
	return string(out), err
}

// Frames for TestGuard.

func ethFrame(dst, src net.HardwareAddr, typ uint16, payload []byte) []byte {
	b := append(append(append([]byte(nil), dst...), src...), byte(typ>>8), byte(typ))
	return append(b, payload...)
}

func ipv4Packet(src, dst string, proto byte, fragOff uint16, payload []byte) []byte {
	h := make([]byte, 20)
	h[0], h[8], h[9] = 0x45, 64, proto
	binary.BigEndian.PutUint16(h[2:], uint16(20+len(payload)))
	binary.BigEndian.PutUint16(h[6:], fragOff)
	copy(h[12:], net.ParseIP(src).To4())
	copy(h[16:], net.ParseIP(dst).To4())
	var sum uint32
	for i := 0; i < 20; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(h[i:]))
	}
	for sum > 0xffff {
		sum = sum&0xffff + sum>>16
	}
	binary.BigEndian.PutUint16(h[10:], ^uint16(sum))
	return append(h, payload...)
}

func udpDatagram(sport, dport uint16, payload []byte) []byte {
	h := make([]byte, 8)
	binary.BigEndian.PutUint16(h[0:], sport)
	binary.BigEndian.PutUint16(h[2:], dport)
	binary.BigEndian.PutUint16(h[4:], uint16(8+len(payload)))
	return append(h, payload...)
}

func arpPacket(op uint16, sha net.HardwareAddr, spa string, tpa string) []byte {
	b := []byte{0, 1, 8, 0, 6, 4, byte(op >> 8), byte(op)}
	b = append(append(b, sha...), net.ParseIP(spa).To4()...)
	return append(append(b, 0, 0, 0, 0, 0, 0), net.ParseIP(tpa).To4()...)
}

// TestGuard: what a guarded port passes into the bridge, frame by frame
// (an unguarded observer on the same bridge sees what passed).
func TestGuard(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() { must(t, Netlink{}.EnsureVNI(47, "", netip.MustParseAddr("192.0.2.1"), 1450)) })
	x := addGuest(t, h, 47, "gx", "02:ec:00:00:00:06", "10.1.0.6", true)
	o := addGuest(t, h, 47, "go", "02:ec:00:00:00:0f", "10.1.0.15", false)
	xm, _ := net.ParseMAC(x.mac)
	other := net.HardwareAddr{2, 0xec, 0, 0, 0, 9}
	bcast := net.HardwareAddr{0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	marker := []byte("ectobase-guard-test")
	udp := func(sport, dport uint16) []byte { return udpDatagram(sport, dport, marker) }
	vlan := append([]byte{0, 7, 8, 0}, ipv4Packet(x.ip, "10.1.0.9", unix.IPPROTO_UDP, 0, udp(1000, 2000))...)
	arp := func(sha net.HardwareAddr, spa, tpa string) []byte {
		return append(arpPacket(1, sha, spa, tpa), marker...)
	}
	for _, c := range []struct {
		name  string
		frame []byte
		pass  bool
	}{
		{"IPv4 of the guest", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet(x.ip, "10.1.0.9", unix.IPPROTO_UDP, 0, udp(1000, 2000))), true},
		{"another source MAC", ethFrame(bcast, other, unix.ETH_P_IP, ipv4Packet(x.ip, "10.1.0.9", unix.IPPROTO_UDP, 0, udp(1000, 2000))), false},
		{"another source address", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet("10.1.0.9", "10.1.0.15", unix.IPPROTO_UDP, 0, udp(1000, 2000))), false},
		{"from port 67 (a DHCP server)", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet(x.ip, "255.255.255.255", unix.IPPROTO_UDP, 0, udp(67, 68))), false},
		{"to port 68 from another port (a forged DHCP reply)", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet(x.ip, "255.255.255.255", unix.IPPROTO_UDP, 0, udp(1234, 68))), false},
		{"to port 68 by unicast (a forged DHCP reply)", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet(x.ip, "10.1.0.15", unix.IPPROTO_UDP, 0, udp(68, 68))), false},
		{"to port 67 (for the DHCP server)", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet("0.0.0.0", "255.255.255.255", unix.IPPROTO_UDP, 0, udp(68, 67))), false},
		{"a later fragment", ethFrame(bcast, xm, unix.ETH_P_IP, ipv4Packet(x.ip, "10.1.0.9", unix.IPPROTO_UDP, 1, udp(67, 68))), true},
		{"to the server's MAC", ethFrame(serverMAC, xm, unix.ETH_P_IP, ipv4Packet(x.ip, "10.1.0.1", unix.IPPROTO_UDP, 0, udp(1000, 2000))), false},
		{"IPv6", ethFrame(bcast, xm, unix.ETH_P_IPV6, append(make([]byte, 40), marker...)), false},
		{"VLAN-tagged", ethFrame(bcast, xm, unix.ETH_P_8021Q, vlan), false},
		{"ARP of the guest", ethFrame(bcast, xm, unix.ETH_P_ARP, arp(xm, x.ip, "10.1.0.9")), true},
		{"an ARP probe", ethFrame(bcast, xm, unix.ETH_P_ARP, arp(xm, "0.0.0.0", "10.1.0.9")), true},
		{"ARP for another address", ethFrame(bcast, xm, unix.ETH_P_ARP, arp(xm, "10.1.0.9", "10.1.0.15")), false},
		{"ARP with another sender MAC", ethFrame(bcast, xm, unix.ETH_P_ARP, arp(other, x.ip, "10.1.0.9")), false},
		{"ARP for the server's address", ethFrame(bcast, xm, unix.ETH_P_ARP, arp(xm, x.ip, "10.1.0.1")), false},
	} {
		fd := capture(t, o.pid, "eth0")
		in(t, x.pid, func() {
			s, err := unix.Socket(unix.AF_PACKET, unix.SOCK_RAW, 0)
			must(t, err)
			defer func() { _ = unix.Close(s) }()
			ifi, _ := net.InterfaceByName("eth0")
			must(t, unix.Sendto(s, c.frame, 0, &unix.SockaddrLinklayer{Ifindex: ifi.Index, Halen: 6, Addr: [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff}}))
		})
		seen := false
		for _, f := range frames(fd, 200*time.Millisecond) {
			if strings.Contains(string(f), string(marker)) {
				seen = true
			}
		}
		if seen != c.pass {
			t.Errorf("%s: passed %v, want %v", c.name, seen, c.pass)
		}
	}
}

// TestDHCPThroughTheGuard: the DHCP server on a guarded port reads what
// the guard then drops: the guest gets its lease and renews it by unicast
// to the server identifier, while none of its DHCP frames, nor its ARP for
// the server, reach the bridge's other ports.
func TestDHCPThroughTheGuard(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() { must(t, Netlink{}.EnsureVNI(50, "", netip.MustParseAddr("192.0.2.1"), 1450)) })
	g := addGuest(t, h, 50, "gd", "02:ec:00:00:00:05", "10.1.0.5", true)
	o := addGuest(t, h, 50, "go", "02:ec:00:00:00:0f", "10.1.0.15", false)
	var srv *dhcpd.Server
	in(t, h, func() {
		mac, _ := net.ParseMAC(g.mac)
		var err error
		srv, err = dhcpd.Serve(g.port, dhcpd.Lease{MAC: mac, Prefix: netip.MustParsePrefix("10.1.0.5/24"), MTU: 1450, ServerMAC: serverMAC}, nil)
		must(t, err)
	})
	t.Cleanup(func() { _ = srv.Close() })
	fd := capture(t, o.pid, "eth0")
	if out, err := run(t, g.pid, "ip", "addr", "flush", "dev", "eth0"); err != nil {
		t.Fatal(out)
	}
	in(t, g.pid, func() {
		c, err := nclient4.New("eth0", nclient4.WithTimeout(2*time.Second), nclient4.WithRetry(2))
		must(t, err)
		defer func() { _ = c.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		l, err := c.Request(ctx)
		if err != nil || !l.ACK.YourIPAddr.Equal(net.IPv4(10, 1, 0, 5)) {
			t.Fatalf("the guest got no lease through the guard: %v, %v", l, err)
		}
	})
	if out, err := run(t, g.pid, "ip", "addr", "add", "10.1.0.5/24", "dev", "eth0"); err != nil {
		t.Fatal(out)
	}
	in(t, g.pid, func() {
		s, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
		must(t, err)
		defer func() { _ = unix.Close(s) }()
		must(t, unix.Bind(s, &unix.SockaddrInet4{Port: 68, Addr: [4]byte{10, 1, 0, 5}}))
		must(t, unix.SetsockoptTimeval(s, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Sec: 3}))
		mac, _ := net.ParseMAC(g.mac)
		req, _ := dhcpv4.New(dhcpv4.WithHwAddr(mac), dhcpv4.WithMessageType(dhcpv4.MessageTypeRequest), dhcpv4.WithClientIP(net.IPv4(10, 1, 0, 5)))
		must(t, unix.Sendto(s, req.ToBytes(), 0, &unix.SockaddrInet4{Port: 67, Addr: [4]byte{10, 1, 0, 1}}))
		buf := make([]byte, 1500)
		n, _, err := unix.Recvfrom(s, buf, 0)
		if err != nil {
			t.Fatalf("the guest's RENEW got no reply through the guard: %v", err)
		}
		if ack, err := dhcpv4.FromBytes(buf[:n]); err != nil || ack.MessageType() != dhcpv4.MessageTypeAck {
			t.Fatalf("RENEW: %v, %v", ack, err)
		}
	})
	for _, f := range frames(fd, 200*time.Millisecond) {
		if len(f) >= 14 && net.HardwareAddr(f[6:12]).String() == g.mac {
			t.Errorf("a frame of the guest's DHCP reached the bridge's other port: % x", f[:min(len(f), 64)])
		}
	}
}
