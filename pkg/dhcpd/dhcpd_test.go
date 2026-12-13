// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dhcpd

import (
	"context"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/insomniacslk/dhcp/dhcpv4"
	"github.com/insomniacslk/dhcp/dhcpv4/nclient4"
	"github.com/vishvananda/netlink"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
)

func TestMain(m *testing.M) { os.Exit(userns.Main(m)) }

var lease = Lease{MAC: net.HardwareAddr{0x02, 0xec, 0, 0, 0, 5}, Prefix: netip.MustParsePrefix("10.1.0.5/24"), MTU: 1450}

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
}

// TestServeOnABridgePort: the server on d0, a bridge port as a tap is,
// leases the lease's MAC with the library's client on d1, the other end,
// and ignores another MAC.
func TestServeOnABridgePort(t *testing.T) {
	userns.Require(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-t"}}))
	must(netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "d0"}, PeerName: "d1"}))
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
	must(netlink.LinkSetMaster(d0, br))
	for _, l := range []netlink.Link{br, d0, d1} {
		must(netlink.LinkSetUp(l))
	}
	s, err := Serve("d0", lease, nil)
	must(err)
	defer func() { _ = s.Close() }()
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
