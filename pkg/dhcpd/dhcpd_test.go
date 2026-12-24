// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dhcpd

import (
	"context"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/insomniacslk/dhcp/dhcpv4"
	"github.com/insomniacslk/dhcp/dhcpv4/nclient4"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
)

func TestMain(m *testing.M) { os.Exit(userns.Main(m)) }

var lease = Lease{
	MAC: net.HardwareAddr{0x02, 0xec, 0, 0, 0, 5}, Prefix: netip.MustParsePrefix("10.1.0.5/24"), MTU: 1450,
	ServerMAC: net.HardwareAddr{0x0a, 0xec, 0, 0, 0, 7},
}

func TestReply(t *testing.T) {
	disc, _ := dhcpv4.NewDiscovery(lease.MAC)
	offer, ok := Reply(disc, lease)
	if !ok || offer.MessageType() != dhcpv4.MessageTypeOffer || !offer.YourIPAddr.Equal(net.IPv4(10, 1, 0, 5)) ||
		!net.IP(offer.SubnetMask()).Equal(net.IPv4(255, 255, 255, 0)) || !offer.ServerIdentifier().Equal(net.IPv4(10, 1, 0, 1)) ||
		offer.IPAddressLeaseTime(0) != LeaseTime || len(offer.Router()) != 0 || len(offer.DNS()) != 0 {
		t.Fatalf("offer: %v", offer.Summary())
	}
	if mtu := offer.Options.Get(dhcpv4.OptionInterfaceMTU); len(mtu) != 2 || mtu[0] != 0x05 || mtu[1] != 0xaa {
		t.Fatalf("MTU option %x, want 05aa (1450)", mtu)
	}
	req, _ := dhcpv4.NewRequestFromOffer(offer)
	if ack, ok := Reply(req, lease); !ok || ack.MessageType() != dhcpv4.MessageTypeAck {
		t.Fatalf("request: %v, %v", ok, ack)
	}
	other, _ := dhcpv4.NewDiscovery(net.HardwareAddr{0x02, 0xec, 0, 0, 0, 6})
	if _, ok := Reply(other, lease); ok {
		t.Fatal("answered another MAC")
	}
	wrong, _ := dhcpv4.NewRequestFromOffer(offer, dhcpv4.WithOption(dhcpv4.OptRequestedIPAddress(net.IPv4(10, 1, 0, 9))))
	if nak, ok := Reply(wrong, lease); !ok || nak.MessageType() != dhcpv4.MessageTypeNak {
		t.Fatalf("a request for another address: %v, %v; want a NAK", ok, nak)
	}
	renew := func(ciaddr net.IP) *dhcpv4.DHCPv4 {
		m, _ := dhcpv4.New(dhcpv4.WithHwAddr(lease.MAC), dhcpv4.WithMessageType(dhcpv4.MessageTypeRequest), dhcpv4.WithClientIP(ciaddr))
		return m
	}
	if ack, ok := Reply(renew(net.IPv4(10, 1, 0, 5)), lease); !ok || ack.MessageType() != dhcpv4.MessageTypeAck {
		t.Fatalf("a RENEW of the lease: %v, %v; want an ACK", ok, ack)
	}
	if nak, ok := Reply(renew(net.IPv4(10, 1, 0, 9)), lease); !ok || nak.MessageType() != dhcpv4.MessageTypeNak {
		t.Fatalf("a RENEW of another address: %v, %v; want a NAK", ok, nak)
	}
	elsewhere, _ := dhcpv4.NewRequestFromOffer(offer, dhcpv4.WithOption(dhcpv4.OptServerIdentifier(net.IPv4(10, 1, 0, 200))))
	if _, ok := Reply(elsewhere, lease); ok {
		t.Fatal("answered a REQUEST for another server's offer")
	}
}

// port makes br-t with the port d0 and its peer d1 (the guest's side, with
// the lease's MAC), up. It waits until both ends are: the kernel drops what is
// sent on a new link before it has a queue, and on a loaded machine that takes a
// moment.
func port(t *testing.T) {
	t.Helper()
	must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-t"}}))
	must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "d0"}, PeerName: "d1"}))
	t.Cleanup(func() {
		for _, n := range []string{"d0", "br-t"} {
			if l, err := netlink.LinkByName(n); err == nil {
				_ = netlink.LinkDel(l)
			}
		}
	})
	br, _ := netlink.LinkByName("br-t")
	d0, _ := netlink.LinkByName("d0")
	d1, _ := netlink.LinkByName("d1")
	must(t, netlink.LinkSetMaster(d0, br))
	must(t, netlink.LinkSetHardwareAddr(d1, lease.MAC))
	for _, l := range []netlink.Link{br, d0, d1} {
		must(t, netlink.LinkSetUp(l))
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		up := 0
		for _, n := range []string{"d0", "d1"} {
			if l, err := netlink.LinkByName(n); err == nil && l.Attrs().OperState == netlink.OperUp {
				up++
			}
		}
		if up == 2 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("d0 and d1 did not come up")
		}
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func serve(t *testing.T) *Server {
	t.Helper()
	s, err := Serve("d0", lease, nil)
	must(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestServeOnABridgePort: the server on d0, a bridge port as a tap is,
// leases the lease's MAC with the library's client on d1, the other end,
// and ignores another MAC.
func TestServeOnABridgePort(t *testing.T) {
	userns.Require(t)
	port(t)
	serve(t)
	ask := func(hw net.HardwareAddr) (*nclient4.Lease, error) {
		c, err := nclient4.New("d1", nclient4.WithHWAddr(hw), nclient4.WithTimeout(2*time.Second), nclient4.WithRetry(1))
		if err != nil {
			return nil, err
		}
		defer func() { _ = c.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return c.Request(ctx)
	}
	got, err := ask(lease.MAC)
	if err != nil {
		t.Fatalf("the lease's MAC got no lease: %v", err)
	}
	if !got.ACK.YourIPAddr.Equal(net.IPv4(10, 1, 0, 5)) {
		t.Fatalf("ACK: %v", got.ACK.Summary())
	}
	if _, err := ask(net.HardwareAddr{0x02, 0xec, 0, 0, 0, 9}); err == nil {
		t.Fatal("another MAC got a lease")
	}
}

// renew sends a REQUEST of a configured guest (ciaddr set) from a UDP
// socket bound to the lease's address on d1, as a guest's client does in
// RENEWING and REBINDING, to dst, and waits for the reply.
func renew(t *testing.T, dst net.IP) (*dhcpv4.DHCPv4, error) {
	t.Helper()
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
	must(t, err)
	defer func() { _ = unix.Close(fd) }()
	must(t, unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_BROADCAST, 1))
	must(t, unix.BindToDevice(fd, "d1"))
	must(t, unix.Bind(fd, &unix.SockaddrInet4{Port: 68, Addr: [4]byte{10, 1, 0, 5}}))
	must(t, unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Sec: 2}))
	req, _ := dhcpv4.New(dhcpv4.WithHwAddr(lease.MAC), dhcpv4.WithMessageType(dhcpv4.MessageTypeRequest), dhcpv4.WithClientIP(net.IPv4(10, 1, 0, 5)))
	var to [4]byte
	copy(to[:], dst.To4())
	if err := unix.Sendto(fd, req.ToBytes(), 0, &unix.SockaddrInet4{Port: 67, Addr: to}); err != nil {
		return nil, err
	}
	buf := make([]byte, 1500)
	n, _, err := unix.Recvfrom(fd, buf, 0)
	if err != nil {
		return nil, err
	}
	return dhcpv4.FromBytes(buf[:n])
}

// TestRenewAndRebind: a configured guest renews by unicast to the server
// identifier (the server answers ARP for it) and rebinds by broadcast,
// from its kernel's UDP socket; both get an ACK from the server
// identifier.
func TestRenewAndRebind(t *testing.T) {
	userns.Require(t)
	port(t)
	d1, _ := netlink.LinkByName("d1")
	must(t, netlink.AddrAdd(d1, &netlink.Addr{IPNet: &net.IPNet{IP: net.IPv4(10, 1, 0, 5), Mask: net.CIDRMask(24, 32)}}))
	serve(t)
	for _, c := range []struct {
		name string
		dst  net.IP
	}{{"RENEW", net.IPv4(10, 1, 0, 1)}, {"REBIND", net.IPv4bcast}} {
		ack, err := renew(t, c.dst)
		if err != nil || ack.MessageType() != dhcpv4.MessageTypeAck || !ack.ServerIdentifier().Equal(net.IPv4(10, 1, 0, 1)) || !ack.YourIPAddr.Equal(net.IPv4(10, 1, 0, 5)) {
			t.Errorf("%s from the guest's address: %v, %v", c.name, ack, err)
		}
	}
	nb, err := netlink.NeighList(d1.Attrs().Index, unix.AF_INET)
	must(t, err)
	for _, n := range nb {
		if n.IP.Equal(net.IPv4(10, 1, 0, 1)) && n.HardwareAddr.String() != lease.ServerMAC.String() {
			t.Errorf("the guest resolved the server identifier to %s, want %s", n.HardwareAddr, lease.ServerMAC)
		}
	}
}

// TestReadSocketTakesOnlyRequests: the server's read socket gets the
// guest's DHCP requests and ARP for the server identifier, and nothing
// else, in or out.
func TestReadSocketTakesOnlyRequests(t *testing.T) {
	userns.Require(t)
	port(t)
	ifc, err := net.InterfaceByName("d0")
	must(t, err)
	r, err := listen(ifc, lease.ServerID())
	must(t, err)
	defer func() { _ = r.Close() }()
	got := make(chan int, 1)
	go func() {
		n := 0
		buf := make([]byte, 2000)
		for {
			_ = r.SetReadDeadline(time.Now().Add(time.Second))
			if _, _, err := r.ReadFrom(buf); err != nil {
				got <- n
				return
			}
			n++
		}
	}()
	// ARP for another address from the guest; frames out of d0.
	_, _ = exec.Command("arping", "-c", "3", "-w", "1", "-I", "d1", "10.1.0.77").CombinedOutput()
	_, _ = exec.Command("arping", "-c", "3", "-w", "1", "-I", "br-t", "10.1.0.78").CombinedOutput()
	if n := <-got; n > 0 {
		t.Errorf("the read socket got %d frames that are no DHCP request", n)
	}
	go func() {
		buf := make([]byte, 2000)
		_ = r.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, _, err := r.ReadFrom(buf)
		if err != nil {
			got <- 0
			return
		}
		got <- 1
	}()
	_, _ = exec.Command("arping", "-D", "-c", "2", "-w", "1", "-I", "d1", "10.1.0.1").CombinedOutput()
	if <-got != 1 {
		t.Error("the read socket did not get ARP for the server identifier")
	}
}

// TestRepliesAreRateLimited: a guest that sends requests in a loop gets a
// burst of replies, then a few a second.
func TestRepliesAreRateLimited(t *testing.T) {
	userns.Require(t)
	port(t)
	serve(t)
	rd, err := unix.Socket(unix.AF_PACKET, unix.SOCK_RAW, int(htons(unix.ETH_P_IP)))
	must(t, err)
	defer func() { _ = unix.Close(rd) }()
	must(t, unix.Bind(rd, &unix.SockaddrLinklayer{Protocol: htons(unix.ETH_P_IP), Ifindex: mustIfc(t, "d1").Index}))
	must(t, unix.SetsockoptInt(rd, unix.SOL_PACKET, unix.PACKET_IGNORE_OUTGOING, 1))
	must(t, unix.SetsockoptTimeval(rd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &unix.Timeval{Usec: 100000}))
	disc, _ := dhcpv4.NewDiscovery(lease.MAC)
	w, err := nclient4.NewRawUDPConn("d1", 68)
	must(t, err)
	defer func() { _ = w.Close() }()
	for range 100 {
		_, _ = w.WriteTo(disc.ToBytes(), &net.UDPAddr{IP: net.IPv4bcast, Port: 67})
	}
	replies := 0
	buf := make([]byte, 2000)
	for end := time.Now().Add(time.Second); time.Now().Before(end); {
		n, _, err := unix.Recvfrom(rd, buf, 0)
		// IPv4, UDP, from port 67.
		if err == nil && n > 36 && buf[12] == 8 && buf[13] == 0 && buf[23] == unix.IPPROTO_UDP && buf[34] == 0 && buf[35] == 67 {
			replies++
		}
	}
	if replies == 0 || replies > ReplyBurst+2*ReplyRate {
		t.Errorf("100 requests in a burst got %d replies, want 1..%d", replies, ReplyBurst+2*ReplyRate)
	}
}

func mustIfc(t *testing.T, name string) *net.Interface {
	t.Helper()
	ifc, err := net.InterfaceByName(name)
	must(t, err)
	return ifc
}

func htons(v uint16) uint16 { return v<<8 | v>>8 }
