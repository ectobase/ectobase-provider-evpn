// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package dhcpd serves one attachment's fixed DHCPv4 lease on its tap:
// it answers only the attachment's MAC, with its address and prefix, the
// lease time, a server identifier and the interface MTU option; no router
// and no DNS yet.
//
// A tap is a bridge port, and the bridge takes a port's frames before the
// stack sees them: a UDP socket, or a packet socket of ETH_P_IP, bound to
// the tap receives nothing. The server reads with an ETH_P_ALL packet
// socket (packet taps run before the bridge) and writes with an ETH_P_IP
// one, so its replies carry the IPv4 ethertype; a frame sent on a tap goes
// to its guest only.
package dhcpd

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"time"

	"github.com/insomniacslk/dhcp/dhcpv4"
	"github.com/insomniacslk/dhcp/dhcpv4/nclient4"
	"github.com/insomniacslk/dhcp/dhcpv4/server4"
	"github.com/mdlayher/packet"
	"golang.org/x/sys/unix"
)

// LeaseTime is the lease time offered: the lease is fixed, so a guest that
// fails to renew (its unicast RENEW goes to an address no one answers)
// rebinds by broadcast long before it ends.
const LeaseTime = 24 * time.Hour

// Lease is what an attachment's guest gets.
type Lease struct {
	MAC    net.HardwareAddr
	Prefix netip.Prefix // the address and its prefix length
	MTU    uint16
}

// ServerID is the server identifier of a lease: the first address of its
// network, which IPAM keeps for a future gateway.
func (l Lease) ServerID() netip.Addr { return l.Prefix.Masked().Addr().Next() }

// Reply returns the reply to req, and false when req is not the lease's
// MAC's DISCOVER or REQUEST. A REQUEST for another address is NAKed.
func Reply(req *dhcpv4.DHCPv4, l Lease) (*dhcpv4.DHCPv4, bool) {
	if req.OpCode != dhcpv4.OpcodeBootRequest || req.ClientHWAddr.String() != l.MAC.String() {
		return nil, false
	}
	var typ dhcpv4.MessageType
	switch req.MessageType() {
	case dhcpv4.MessageTypeDiscover:
		typ = dhcpv4.MessageTypeOffer
	case dhcpv4.MessageTypeRequest:
		typ = dhcpv4.MessageTypeAck
		if want := req.RequestedIPAddress(); want != nil && !want.Equal(l.Prefix.Addr().AsSlice()) {
			typ = dhcpv4.MessageTypeNak
		}
	default:
		return nil, false
	}
	server := net.IP(l.ServerID().AsSlice())
	mods := []dhcpv4.Modifier{dhcpv4.WithMessageType(typ), dhcpv4.WithServerIP(server), dhcpv4.WithOption(dhcpv4.OptServerIdentifier(server))}
	if typ != dhcpv4.MessageTypeNak {
		mtu := make([]byte, 2)
		binary.BigEndian.PutUint16(mtu, l.MTU)
		mods = append(mods,
			dhcpv4.WithYourIP(net.IP(l.Prefix.Addr().AsSlice())),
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
type Server struct{ s *server4.Server }

// Serve serves l on the tap ifname until Close.
func Serve(ifname string, l Lease, log *slog.Logger) (*Server, error) {
	conn, err := portConn(ifname)
	if err != nil {
		return nil, fmt.Errorf("dhcpd on %s: %w", ifname, err)
	}
	s, err := server4.NewServer(ifname, nil, func(c net.PacketConn, peer net.Addr, m *dhcpv4.DHCPv4) {
		resp, ok := Reply(m, l)
		if !ok {
			return
		}
		if _, err := c.WriteTo(resp.ToBytes(), peer); err != nil && log != nil {
			log.Warn("dhcpd: sending a reply", "tap", ifname, "error", err)
		}
	}, server4.WithConn(conn))
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	go func() { _ = s.Serve() }()
	return &Server{s: s}, nil
}

// Close stops the server.
func (s *Server) Close() error { return s.s.Close() }

// conn reads from one packet socket and writes to another.
type conn struct {
	net.PacketConn
	w net.PacketConn
}

func (c conn) WriteTo(b []byte, addr net.Addr) (int, error) { return c.w.WriteTo(b, addr) }
func (c conn) Close() error {
	_ = c.w.Close()
	return c.PacketConn.Close()
}

func portConn(name string) (net.PacketConn, error) {
	ifc, err := net.InterfaceByName(name)
	if err != nil {
		return nil, err
	}
	all, err := packet.Listen(ifc, packet.Datagram, unix.ETH_P_ALL, nil)
	if err != nil {
		return nil, err
	}
	ip, err := packet.Listen(ifc, packet.Datagram, unix.ETH_P_IP, nil)
	if err != nil {
		_ = all.Close()
		return nil, err
	}
	bound := &net.UDPAddr{Port: dhcpv4.ServerPort}
	return conn{PacketConn: nclient4.NewBroadcastUDPConn(all, bound), w: nclient4.NewBroadcastUDPConn(ip, bound)}, nil
}
