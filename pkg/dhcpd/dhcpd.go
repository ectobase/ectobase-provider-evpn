// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package dhcpd serves one attachment's fixed DHCPv4 lease on its tap:
// it answers only the attachment's MAC, with its address and prefix, the
// lease time, a server identifier and the interface MTU option; no router
// and no DNS yet.
//
// A tap is a bridge port, and the bridge takes a port's frames before the
// stack sees them: a UDP socket bound to the tap receives nothing. The
// server reads the guest's frames with a packet socket of ETH_P_ALL
// (packet taps run before the bridge, and before the tap's tc ingress,
// whose guard drops what the server read), filtered in the kernel to DHCP
// requests and ARP questions for the server identifier, and ignoring the
// frames the tap sends. It writes whole frames with a packet socket that
// receives nothing: from the server's MAC and identifier, to the guest's
// MAC, and to the guest's address when it has one (a renewing guest's
// kernel takes no reply from 0.0.0.0, and its unicast RENEW goes to the
// server identifier, whose ARP the server answers). A frame sent on a tap
// goes to its guest only.
package dhcpd

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/insomniacslk/dhcp/dhcpv4"
	"github.com/mdlayher/packet"
	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"
)

// LeaseTime is the lease time offered. The lease is fixed: a guest renews
// it at half of it from the server on its own tap.
const LeaseTime = 24 * time.Hour

// ReplyBurst and ReplyRate bound the replies (DHCP and ARP) of a server:
// a burst of ReplyBurst, then ReplyRate a second.
const (
	ReplyBurst = 10
	ReplyRate  = 2
)

// Lease is what an attachment's guest gets.
type Lease struct {
	MAC    net.HardwareAddr
	Prefix netip.Prefix // the address and its prefix length
	MTU    uint16
	// ServerMAC is the server's MAC: its replies come from it, and it
	// answers ARP for the server identifier with it. Required; the same
	// for every lease of a VNI on every host, so a migrated guest's ARP
	// entry stays right.
	ServerMAC net.HardwareAddr
}

// ServerID is the server identifier of a lease: the first address of its
// network, which IPAM keeps for a future gateway (which must answer for it
// as the server does).
func (l Lease) ServerID() netip.Addr { return l.Prefix.Masked().Addr().Next() }

// Reply returns the reply to req, and false when req is not the lease's
// MAC's DISCOVER or REQUEST, or a REQUEST for another server's offer. A
// REQUEST for another address (requested, or the client's own when it
// renews) is NAKed.
func Reply(req *dhcpv4.DHCPv4, l Lease) (*dhcpv4.DHCPv4, bool) {
	if req.OpCode != dhcpv4.OpcodeBootRequest || req.ClientHWAddr.String() != l.MAC.String() {
		return nil, false
	}
	server := net.IP(l.ServerID().AsSlice())
	addr := net.IP(l.Prefix.Addr().AsSlice())
	var typ dhcpv4.MessageType
	switch req.MessageType() {
	case dhcpv4.MessageTypeDiscover:
		typ = dhcpv4.MessageTypeOffer
	case dhcpv4.MessageTypeRequest:
		if sid := req.ServerIdentifier(); sid != nil && !sid.Equal(server) {
			return nil, false
		}
		typ = dhcpv4.MessageTypeAck
		want := req.RequestedIPAddress()
		if want == nil || want.IsUnspecified() {
			want = req.ClientIPAddr
		}
		if want != nil && !want.IsUnspecified() && !want.Equal(addr) {
			typ = dhcpv4.MessageTypeNak
		}
	default:
		return nil, false
	}
	mods := []dhcpv4.Modifier{dhcpv4.WithMessageType(typ), dhcpv4.WithServerIP(server), dhcpv4.WithOption(dhcpv4.OptServerIdentifier(server))}
	if typ != dhcpv4.MessageTypeNak {
		mtu := make([]byte, 2)
		binary.BigEndian.PutUint16(mtu, l.MTU)
		mods = append(mods,
			dhcpv4.WithYourIP(addr),
			dhcpv4.WithNetmask(net.CIDRMask(l.Prefix.Bits(), 32)),
			dhcpv4.WithLeaseTime(uint32(LeaseTime/time.Second)),
			dhcpv4.WithOption(dhcpv4.Option{Code: dhcpv4.OptionInterfaceMTU, Value: dhcpv4.OptionGeneric{Data: mtu}}),
		)
	}
	resp, err := dhcpv4.NewReplyFromRequest(req, mods...)
	if err != nil {
		return nil, false
	}
	return resp, true
}

// Server is a running DHCPv4 server on one tap.
type Server struct {
	r, w    *packet.Conn
	l       Lease
	ifname  string
	log     *slog.Logger
	limiter limiter

	mu     sync.Mutex
	closed bool
	err    error
	done   chan struct{}
}

// Serve serves l on the tap ifname until Close.
func Serve(ifname string, l Lease, log *slog.Logger) (*Server, error) {
	if len(l.MAC) != 6 || len(l.ServerMAC) != 6 || !l.Prefix.Addr().Is4() {
		return nil, fmt.Errorf("dhcpd on %s: a lease needs the guest's MAC, an IPv4 prefix and the server's MAC", ifname)
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	ifc, err := net.InterfaceByName(ifname)
	if err != nil {
		return nil, fmt.Errorf("dhcpd on %s: %w", ifname, err)
	}
	r, err := listen(ifc, l.ServerID())
	if err != nil {
		return nil, fmt.Errorf("dhcpd on %s: %w", ifname, err)
	}
	// Protocol 0: a socket that receives nothing; the kernel takes a sent
	// frame's protocol from its Ethernet header.
	w, err := packet.Listen(ifc, packet.Raw, 0, nil)
	if err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("dhcpd on %s: %w", ifname, err)
	}
	s := &Server{r: r, w: w, l: l, ifname: ifname, log: log, limiter: newLimiter(ReplyBurst, ReplyRate), done: make(chan struct{})}
	go s.serve()
	return s, nil
}

// listen opens the read socket on ifc: raw frames that the interface
// receives (never those it sends), filtered in the kernel to IPv4 UDP to
// port 67 and ARP requests for server.
func listen(ifc *net.Interface, server netip.Addr) (*packet.Conn, error) {
	filter, err := readFilter(server)
	if err != nil {
		return nil, err
	}
	c, err := packet.Listen(ifc, packet.Raw, unix.ETH_P_ALL, &packet.Config{Filter: filter})
	if err != nil {
		return nil, err
	}
	rc, err := c.SyscallConn()
	if err == nil {
		cerr := rc.Control(func(fd uintptr) {
			err = unix.SetsockoptInt(int(fd), unix.SOL_PACKET, unix.PACKET_IGNORE_OUTGOING, 1)
		})
		if err == nil {
			err = cerr
		}
	}
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("PACKET_IGNORE_OUTGOING: %w", err)
	}
	return c, nil
}

// readFilter is the read socket's classic BPF filter, on frames from their
// Ethernet header: `ip and udp dst port 67` (first fragments, no VLAN tag)
// or an ARP request for server.
func readFilter(server netip.Addr) ([]bpf.RawInstruction, error) {
	var srv uint32
	if server.Is4() {
		a := server.As4()
		srv = binary.BigEndian.Uint32(a[:])
	}
	return assemble([]step{
		{ins: bpf.LoadExtension{Num: bpf.ExtVLANTagPresent}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: 0}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 12, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.ETH_P_ARP}, yes: "arp"},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: unix.ETH_P_IP}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 23, Size: 1}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: unix.IPPROTO_UDP}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 20, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpBitsSet, Val: 0x1fff}, yes: "drop"},
		{ins: bpf.LoadMemShift{Off: 14}},
		{ins: bpf.LoadIndirect{Off: 16, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: 67}, yes: "take"},
		{ins: bpf.RetConstant{Val: 0}},
		{label: "arp", ins: bpf.LoadAbsolute{Off: 20, Size: 2}},
		{ins: bpf.JumpIf{Cond: bpf.JumpNotEqual, Val: 1}, yes: "drop"},
		{ins: bpf.LoadAbsolute{Off: 38, Size: 4}},
		{ins: bpf.JumpIf{Cond: bpf.JumpEqual, Val: srv}, yes: "take"},
		{label: "drop", ins: bpf.RetConstant{Val: 0}},
		{label: "take", ins: bpf.RetConstant{Val: 0x40000}},
	})
}

// Close stops the server.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	err := errors.Join(s.r.Close(), s.w.Close())
	<-s.done
	return err
}

// Done is closed once the server stopped: after Close, or after its socket
// failed (Err says why).
func (s *Server) Done() <-chan struct{} { return s.done }

// Err is why the server stopped by itself; nil while it runs or after
// Close.
func (s *Server) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Server) serve() {
	defer close(s.done)
	buf := make([]byte, 1<<16)
	for {
		n, _, err := s.r.ReadFrom(buf)
		if err != nil {
			s.mu.Lock()
			if !s.closed {
				s.err = err
				s.log.Error("dhcpd: reading", "tap", s.ifname, "error", err)
			}
			s.mu.Unlock()
			return
		}
		reply := s.handle(buf[:n])
		if reply == nil {
			continue
		}
		if !s.limiter.take(time.Now()) {
			s.log.Debug("dhcpd: reply dropped, rate limited", "tap", s.ifname)
			continue
		}
		if _, err := s.w.WriteTo(reply, &packet.Addr{HardwareAddr: net.HardwareAddr(reply[0:6])}); err != nil {
			s.log.Warn("dhcpd: sending a reply", "tap", s.ifname, "error", err)
		}
	}
}

// handle returns the frame that answers frame, or nil.
func (s *Server) handle(frame []byte) []byte {
	if len(frame) < 14 || net.HardwareAddr(frame[6:12]).String() != s.l.MAC.String() {
		return nil
	}
	switch binary.BigEndian.Uint16(frame[12:14]) {
	case unix.ETH_P_ARP:
		return s.arp(frame[14:])
	case unix.ETH_P_IP:
		ip := frame[14:]
		if len(ip) < 20 {
			return nil
		}
		ihl := int(ip[0]&0x0f) * 4
		if ihl < 20 || len(ip) < ihl+8 {
			return nil
		}
		udp := ip[ihl:]
		end := int(binary.BigEndian.Uint16(udp[4:6]))
		if end < 8 || end > len(udp) {
			return nil
		}
		req, err := dhcpv4.FromBytes(udp[8:end])
		if err != nil {
			return nil
		}
		resp, ok := Reply(req, s.l)
		if !ok {
			return nil
		}
		dst := netip.IPv4Unspecified()
		if a, ok := netip.AddrFromSlice(req.ClientIPAddr.To4()); ok && resp.MessageType() != dhcpv4.MessageTypeNak {
			dst = a // RENEWING, REBINDING: the guest has its address
		}
		if dst.IsUnspecified() {
			dst = netip.AddrFrom4([4]byte{255, 255, 255, 255})
		}
		return s.frame(req.ClientHWAddr, unix.ETH_P_IP, ipv4UDP(s.l.ServerID(), dst, dhcpv4.ServerPort, dhcpv4.ClientPort, resp.ToBytes()))
	}
	return nil
}

// arp answers an ARP request of the guest for the server identifier.
func (s *Server) arp(p []byte) []byte {
	if len(p) < 28 || binary.BigEndian.Uint16(p[0:2]) != 1 || binary.BigEndian.Uint16(p[2:4]) != unix.ETH_P_IP ||
		p[4] != 6 || p[5] != 4 || binary.BigEndian.Uint16(p[6:8]) != 1 {
		return nil
	}
	sha, spa, tpa := p[8:14], p[14:18], p[24:28]
	if net.HardwareAddr(sha).String() != s.l.MAC.String() || netip.AddrFrom4([4]byte(tpa)) != s.l.ServerID() {
		return nil
	}
	srv := s.l.ServerID().As4()
	reply := []byte{0, 1, 8, 0, 6, 4, 0, 2}
	reply = append(reply, s.l.ServerMAC...)
	reply = append(reply, srv[:]...)
	reply = append(reply, sha...)
	reply = append(reply, spa...)
	return s.frame(net.HardwareAddr(sha), unix.ETH_P_ARP, reply)
}

func (s *Server) frame(dst net.HardwareAddr, typ uint16, payload []byte) []byte {
	b := make([]byte, 0, 14+len(payload))
	b = append(b, dst...)
	b = append(b, s.l.ServerMAC...)
	b = binary.BigEndian.AppendUint16(b, typ)
	return append(b, payload...)
}

// ipv4UDP is an IPv4 packet with a UDP datagram, checksums included.
func ipv4UDP(src, dst netip.Addr, sport, dport int, payload []byte) []byte {
	s, d := src.As4(), dst.As4()
	udp := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint16(udp[0:], uint16(sport))
	binary.BigEndian.PutUint16(udp[2:], uint16(dport))
	binary.BigEndian.PutUint16(udp[4:], uint16(8+len(payload)))
	udp = append(udp, payload...)
	pseudo := append(append(append([]byte{}, s[:]...), d[:]...), 0, unix.IPPROTO_UDP, byte(len(udp)>>8), byte(len(udp)))
	sum := checksum(append(pseudo, udp...))
	if sum == 0 {
		sum = 0xffff
	}
	binary.BigEndian.PutUint16(udp[6:], sum)
	ip := make([]byte, 20, 20+len(udp))
	ip[0], ip[1], ip[8], ip[9] = 0x45, 0x10, 64, unix.IPPROTO_UDP
	binary.BigEndian.PutUint16(ip[2:], uint16(20+len(udp)))
	copy(ip[12:], s[:])
	copy(ip[16:], d[:])
	binary.BigEndian.PutUint16(ip[10:], checksum(ip))
	return append(ip, udp...)
}

func checksum(b []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(b); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i:]))
	}
	if len(b)%2 == 1 {
		sum += uint32(b[len(b)-1]) << 8
	}
	for sum > 0xffff {
		sum = sum&0xffff + sum>>16
	}
	return ^uint16(sum)
}

// limiter is a token bucket.
type limiter struct {
	tokens, burst, rate float64
	last                time.Time
}

func newLimiter(burst, rate int) limiter {
	return limiter{tokens: float64(burst), burst: float64(burst), rate: float64(rate)}
}

func (l *limiter) take(now time.Time) bool {
	if !l.last.IsZero() {
		l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	}
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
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
