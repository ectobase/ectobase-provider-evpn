// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netlink/nl"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// vhost is a host of a test fabric: a network namespace with VNI 100.
type vhost struct {
	pid  int
	vtep netip.Addr
}

// fabricOf makes n hosts, 192.0.2.1 and up, on one underlay: a bridge in the
// test's namespace.
func fabricOf(t *testing.T, n int) []*vhost {
	t.Helper()
	must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "underlay"}}))
	under, err := netlink.LinkByName("underlay")
	must(t, err)
	t.Cleanup(func() { _ = netlink.LinkDel(under) })
	must(t, netlink.LinkSetUp(under))
	var hosts []*vhost
	for i := range n {
		h := &vhost{pid: netnsProc(t), vtep: netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)})}
		port := "u" + strconv.Itoa(i)
		must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: port}, PeerName: "uplink"}))
		l, _ := netlink.LinkByName(port)
		t.Cleanup(func() { _ = netlink.LinkDel(l) })
		must(t, netlink.LinkSetMaster(l, under))
		must(t, netlink.LinkSetUp(l))
		up, _ := netlink.LinkByName("uplink")
		must(t, netlink.LinkSetNsPid(up, h.pid))
		in(t, h.pid, func() {
			up, err := netlink.LinkByName("uplink")
			must(t, err)
			must(t, netlink.AddrAdd(up, &netlink.Addr{IPNet: &net.IPNet{IP: h.vtep.AsSlice(), Mask: net.CIDRMask(24, 32)}}))
			must(t, netlink.LinkSetUp(up))
			must(t, Netlink{}.EnsureVNI(100, "", h.vtep, 1450))
		})
		hosts = append(hosts, h)
	}
	return hosts
}

// program makes h's VNI what the agent would for its locals and the routes.
func (h *vhost) program(t *testing.T, locals []Local, rs ...routes.Route) {
	t.Helper()
	in(t, h.pid, func() {
		have, err := Netlink{}.ReadFDB(100)
		must(t, err)
		must(t, Netlink{}.WriteFDB(100, have, Desired(h.vtep, map[uint32][]Local{100: locals}, rs)[100]))
	})
}

// uncheck makes h's VXLAN device as an agent before the source check left it.
func (h *vhost) uncheck(t *testing.T) {
	t.Helper()
	in(t, h.pid, func() {
		vx, err := netlink.LinkByName(VXLANName(100))
		must(t, err)
		must(t, setLocked(vx, false))
		req := nl.NewNetlinkRequest(unix.RTM_NEWLINK, unix.NLM_F_ACK)
		msg := nl.NewIfInfomsg(unix.AF_UNSPEC)
		msg.Index = int32(vx.Attrs().Index)
		req.AddData(msg)
		info := nl.NewRtAttr(unix.IFLA_LINKINFO, nil)
		info.AddRtAttr(nl.IFLA_INFO_KIND, nl.NonZeroTerminated("vxlan"))
		info.AddRtAttr(nl.IFLA_INFO_DATA, nil).AddRtAttr(nl.IFLA_VXLAN_LEARNING, []byte{0})
		req.AddData(info)
		_, err = req.Execute(unix.NETLINK_ROUTE, 0)
		must(t, err)
		if fdb, err := (Netlink{}).ReadFDB(100); err != nil || fdb.Checked {
			t.Fatalf("the source check is still on: %+v, %v", fdb, err)
		}
	})
}

// vxFDB is the VXLAN device's own entries of mac, as `bridge` prints them.
func (h *vhost) vxFDB(t *testing.T, mac string) []string {
	t.Helper()
	out, err := run(t, h.pid, "bridge", "fdb", "show", "dev", VXLANName(100))
	if err != nil {
		t.Fatalf("bridge fdb: %v: %s", err, out)
	}
	var lines []string
	for l := range strings.Lines(out) {
		if strings.HasPrefix(l, mac) && strings.Contains(l, " dst ") {
			lines = append(lines, strings.TrimSpace(l))
		}
	}
	return lines
}

// packets is a raw socket on the guest's interface.
func (g *guest) packets(t *testing.T) int {
	t.Helper()
	var fd int
	in(t, g.pid, func() {
		var err error
		fd, err = unix.Socket(unix.AF_PACKET, unix.SOCK_RAW, 0)
		must(t, err)
		ifi, err := net.InterfaceByName("eth0")
		must(t, err)
		must(t, unix.Bind(fd, &unix.SockaddrLinklayer{Ifindex: ifi.Index}))
	})
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}

// datagram is a UDP frame of g's to a guest, with text in it.
func (g *guest) datagram(to *guest, text string) []byte {
	src, _ := net.ParseMAC(g.mac)
	dst, _ := net.ParseMAC(to.mac)
	return ethFrame(dst, src, unix.ETH_P_IP, ipv4Packet(g.ip, to.ip, unix.IPPROTO_UDP, 0, udpDatagram(5000, 5000, []byte(text))))
}

// question is a broadcast ARP request of g's for an address no one has: it
// tells every guest it reaches that g's address is at g's MAC. (The sender's
// bridge keeps a request for the sender's own address off the fabric.)
func (g *guest) question() []byte {
	mac, _ := net.ParseMAC(g.mac)
	return ethFrame(bytes.Repeat([]byte{0xff}, 6), mac, unix.ETH_P_ARP, arpPacket(1, mac, g.ip, "10.1.0.99"))
}

// reaches sends a datagram and an ARP question of from's and says which
// of them arrive at to.
func reaches(t *testing.T, from, to *guest) (unicast, arp bool) {
	t.Helper()
	in, out := capture(t, to.pid, "eth0"), from.packets(t)
	text := fmt.Sprintf("from %s at %d", from.port, time.Now().UnixNano())
	for _, f := range [][]byte{from.datagram(to, text), from.question()} {
		if _, err := unix.Write(out, f); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range frames(in, 200*time.Millisecond) {
		unicast = unicast || bytes.Contains(f, []byte(text))
		arp = arp || bytes.HasPrefix(f, from.question())
	}
	return unicast, arp
}

func wantReaches(t *testing.T, from, to *guest, want bool, when string) {
	t.Helper()
	if unicast, arp := reaches(t, from, to); unicast != want || arp != want {
		t.Errorf("%s: %s's datagram reached %s: %v, its ARP question: %v; want %v", when, from.port, to.port, unicast, arp, want)
	}
}

func macip(g *guest, h *vhost, epoch uint32) routes.Route {
	return routes.Route{Kind: routes.MACIP, VNI: 100, Node: h.vtep.String(), MAC: g.mac, IP: g.ip, LocalPref: routes.PrefActive, Epoch: epoch}
}

func floods(h *vhost) routes.Route {
	return routes.Route{Kind: routes.IMET, VNI: 100, Node: h.vtep.String()}
}

// TestOnlyRoutedSendersAreTaken: a holder's old copy runs on, on a host whose
// routes were withdrawn, and still sends to the peer it knows. The peer's
// host takes its frames while its route stands, none once that is withdrawn,
// and none either once the MAC lives elsewhere: on a third host, and on the
// peer's own. With a new route the old host is heard again at once.
func TestOnlyRoutedSendersAreTaken(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 3)
	oldHost, peerHost, newHost := hosts[0], hosts[1], hosts[2]
	const mac, ip = "02:ec:00:00:00:01", "10.1.0.5"
	old := addGuest(t, oldHost.pid, 100, "old", mac, ip, true)
	peer := addGuest(t, peerHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", true)
	next := addGuest(t, newHost.pid, 100, "new", mac, ip, true)
	peerRoute, locals := macip(peer, peerHost, 1), []Local{{MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}
	all := []routes.Route{floods(oldHost), floods(peerHost), floods(newHost), peerRoute}
	// The old host never hears of anything after this.
	oldHost.program(t, []Local{{MAC: mac, Tap: "old", Active: true, Epoch: 1}}, append(all, macip(old, oldHost, 1))...)
	newHost.program(t, []Local{{MAC: mac, Tap: "new", Active: true, Epoch: 2}}, all...)

	wantReaches(t, old, peer, false, "before the first route")
	peerHost.program(t, locals, append(all, macip(old, oldHost, 1))...)
	wantReaches(t, old, peer, true, "routed")

	peerHost.program(t, locals, all...)
	wantReaches(t, old, peer, false, "withdrawn")
	wantReaches(t, old, peer, false, "withdrawn, sent again")

	peerHost.program(t, locals, append(all, macip(next, newHost, 2))...)
	wantReaches(t, old, peer, false, "the MAC on a third host")
	wantReaches(t, next, peer, true, "the new holder")
	wantReaches(t, old, peer, false, "the MAC on a third host, after the new holder sent")

	peerHost.program(t, locals, append(all, macip(old, oldHost, 3))...)
	wantReaches(t, old, peer, true, "routed again on the old host")
	wantReaches(t, next, peer, false, "the third host after that")

	// The MAC's holder on the peer's own host: nobody else is it.
	here := addGuest(t, peerHost.pid, 100, "here", mac, ip, true)
	peerHost.program(t, append(locals, Local{MAC: mac, Tap: "here", Active: true, Epoch: 4}), all...)
	wantReaches(t, old, peer, false, "the MAC on the peer's host")
	wantReaches(t, here, peer, true, "the holder on the peer's host")
}

// TestAFencedSenderLeavesItsNeighbours: two guests ran on a host that is lost. Once
// the route of one is withdrawn, its frames are dropped, while the other, at the
// same VTEP, is heard and sent to as before, until its own route goes.
func TestAFencedSenderLeavesItsNeighbours(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 2)
	lostHost, peerHost := hosts[0], hosts[1]
	fenced := addGuest(t, lostHost.pid, 100, "fenced", "02:ec:00:00:00:01", "10.1.0.5", true)
	stays := addGuest(t, lostHost.pid, 100, "stays", "02:ec:00:00:00:03", "10.1.0.7", true)
	peer := addGuest(t, peerHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", true)
	locals := []Local{{MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}
	all := []routes.Route{floods(lostHost), floods(peerHost), macip(peer, peerHost, 1), macip(stays, lostHost, 1)}
	// The lost host never hears of anything after this.
	lostHost.program(t, []Local{{MAC: fenced.mac, Tap: "fenced", Active: true, Epoch: 1}, {MAC: stays.mac, Tap: "stays", Active: true, Epoch: 1}}, all...)
	peerHost.program(t, locals, append(all, macip(fenced, lostHost, 1))...)
	wantReaches(t, fenced, peer, true, "before the Fence")

	peerHost.program(t, locals, all...)
	wantReaches(t, fenced, peer, false, "fenced")
	wantReaches(t, stays, peer, true, "its neighbour fenced")
	if unicast, _ := reaches(t, peer, stays); !unicast {
		t.Error("the fenced guest's neighbour is not sent to any more")
	}

	peerHost.program(t, locals, floods(peerHost), macip(peer, peerHost, 1))
	wantReaches(t, stays, peer, false, "fenced too")
}

// TestAReturnedHostBeforeItsDetach: a host is back and follows the fabric, with an
// attachment that ended while it was away and is not detached yet; its MAC has a
// new holder elsewhere, at a lower epoch. Until the Detach the host's own guests
// go on with the old one and do not hear the new (a known gap); the other hosts
// never hear the old one. Once its tap is gone, nothing of it is left.
func TestAReturnedHostBeforeItsDetach(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 2)
	back, newHost := hosts[0], hosts[1]
	const mac, ip = "02:ec:00:00:00:01", "10.1.0.5"
	old := addGuest(t, back.pid, 100, "old", mac, ip, true)
	beside := addGuest(t, back.pid, 100, "beside", "02:ec:00:00:00:03", "10.1.0.7", true)
	next := addGuest(t, newHost.pid, 100, "new", mac, ip, true)
	peer := addGuest(t, newHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", true)
	all := []routes.Route{floods(back), floods(newHost), macip(beside, back, 1), macip(next, newHost, 1), macip(peer, newHost, 1)}
	here := []Local{{MAC: beside.mac, Tap: "beside", Active: true, Epoch: 1}}
	newHost.program(t, []Local{{MAC: mac, Tap: "new", Active: true, Epoch: 1}, {MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}, all...)
	back.program(t, append(here, Local{MAC: mac, Tap: "old", Active: true, Epoch: 5}), all...)
	wantReaches(t, old, beside, true, "not detached")
	wantReaches(t, next, beside, false, "the old one not detached")
	wantReaches(t, old, peer, false, "not detached, to another host")

	in(t, back.pid, func() {
		tap, err := netlink.LinkByName("old")
		must(t, err)
		must(t, netlink.LinkDel(tap))
	})
	back.program(t, here, all...)
	wantReaches(t, next, beside, true, "the old one detached")
	if unicast, _ := reaches(t, beside, next); !unicast {
		t.Error("the returned host's guests do not reach the MAC's new holder after the Detach")
	}
}

// TestLearnedEntriesDecideNothing: what the VXLAN device learned from a
// sender without a route (the check needs its learning) is not reported as
// the agent's, takes none of a guest's frames, and gives way to the static
// entry of a later route, whether it was learned from the VTEP of that
// route or from another; it never takes the static entry's place.
func TestLearnedEntriesDecideNothing(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 3)
	a, peerHost, b := hosts[0], hosts[1], hosts[2]
	const mac, ip = "02:ec:00:00:00:01", "10.1.0.5"
	atA := addGuest(t, a.pid, 100, "ga", mac, ip, true)
	atB := addGuest(t, b.pid, 100, "gb", mac, ip, true)
	peer := addGuest(t, peerHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", false)
	local := []Local{{MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}
	for _, h := range []*vhost{a, b} {
		h.program(t, []Local{{MAC: mac, Tap: map[*vhost]string{a: "ga", b: "gb"}[h], Active: true, Epoch: 1}}, floods(peerHost), macip(peer, peerHost, 1))
	}
	for _, c := range []struct {
		name        string
		from, route *vhost
	}{{"learned from the route's VTEP", b, b}, {"learned from another VTEP", a, b}} {
		peerHost.program(t, local)
		for _, l := range peerHost.vxFDB(t, mac) {
			if strings.Contains(l, "permanent") {
				t.Fatalf("%s: a static entry of %s without a route: %s", c.name, mac, l)
			}
		}
		wantReaches(t, map[*vhost]*guest{a: atA, b: atB}[c.from], peer, false, c.name+", without a route")
		if got := peerHost.vxFDB(t, mac); len(got) != 1 || strings.Contains(got[0], "permanent") || !strings.Contains(got[0], "dst "+c.from.vtep.String()+" ") {
			t.Fatalf("%s: vx-100's entries of %s: %q, want one learned at %s", c.name, mac, got, c.from.vtep)
		}
		in(t, peerHost.pid, func() {
			if fdb, err := (Netlink{}).ReadFDB(100); err != nil || len(fdb.Unicast) != 0 || !fdb.Checked {
				t.Errorf("%s: ReadFDB = %+v, %v; want no unicast entry, checked", c.name, fdb, err)
			}
		})
		// A guest's frames to the MAC, and its broadcasts, stay on the host.
		var seen []int
		for _, h := range []*vhost{a, b} {
			seen = append(seen, capture(t, h.pid, "uplink"))
		}
		text := "astray " + c.name
		raw := peer.packets(t)
		broadcast := peer.datagram(atA, text)
		copy(broadcast, bytes.Repeat([]byte{0xff}, 6))
		for range 5 {
			for _, f := range [][]byte{peer.datagram(atA, text), broadcast} {
				_, err := unix.Write(raw, f)
				must(t, err)
			}
		}
		for i, fd := range seen {
			for _, f := range frames(fd, 100*time.Millisecond) {
				if bytes.Contains(f, []byte(text)) {
					t.Errorf("%s: a guest's frame went to %s, which has no route", c.name, []*vhost{a, b}[i].vtep)
				}
			}
		}
		// The route: one entry, static, at its VTEP, whoever sends then.
		peerHost.program(t, local, macip(atB, c.route, 2))
		check := func(when string) {
			t.Helper()
			if got := peerHost.vxFDB(t, mac); len(got) != 1 || !strings.Contains(got[0], "permanent") || !strings.Contains(got[0], "dst "+c.route.vtep.String()+" ") {
				t.Errorf("%s, %s: vx-100's entries of %s: %q, want one permanent at %s", c.name, when, mac, got, c.route.vtep)
			}
		}
		check("routed")
		wantReaches(t, atA, peer, false, c.name+", the other VTEP")
		check("after the other VTEP sent")
		wantReaches(t, atB, peer, true, c.name+", the route's VTEP")
		check("after the route's VTEP sent")
	}
}

// TestNoFrameSlipsThroughAWrite: a route to one VTEP is written and withdrawn
// again and again while another, unrouted VTEP sends frames of the MAC all
// the time, and a guest sends to it: none of either gets through, not even
// between the writes of one change, and every route written is one static
// entry whatever was learned just before.
func TestNoFrameSlipsThroughAWrite(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 3)
	stray, peerHost, holder := hosts[0], hosts[1], hosts[2]
	const mac, ip = "02:ec:00:00:00:01", "10.1.0.5"
	old := addGuest(t, stray.pid, 100, "old", mac, ip, true)
	peer := addGuest(t, peerHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", true)
	stray.program(t, []Local{{MAC: mac, Tap: "old", Active: true, Epoch: 1}}, macip(peer, peerHost, 1), floods(peerHost))
	local := []Local{{MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}
	in, out := stream(t, old, peer, "in"), stream(t, peer, old, "out")
	for i := range 100 {
		peerHost.program(t, local, macip(old, holder, 2))
		if got := peerHost.vxFDB(t, mac); len(got) != 1 || !strings.Contains(got[0], "permanent") || !strings.Contains(got[0], "dst "+holder.vtep.String()+" ") {
			t.Fatalf("write %d: vx-100's entries of %s: %q, want one permanent at %s", i, mac, got, holder.vtep)
		}
		peerHost.program(t, local)
		time.Sleep(3 * time.Millisecond) // to learn it again
	}
	for what, stop := range map[string]func() ([]time.Time, []arrival){"the unrouted sender's frames to the guest": in, "the guest's frames to the unrouted sender": out} {
		if sent, got := stop(); len(sent) < 300 || len(got) != 0 {
			t.Errorf("%s: %d of %d arrived, want none", what, len(got), len(sent))
		}
	}
}

// arrival is a numbered datagram a stream delivered.
type arrival struct {
	n  int
	at time.Time
}

// stream sends numbered datagrams from one guest to another every
// millisecond until stop, which returns when each was sent and which arrived.
func stream(t *testing.T, from, to *guest, name string) (stop func() (sent []time.Time, got []arrival)) {
	t.Helper()
	fd, out := capture(t, to.pid, "eth0"), from.packets(t)
	must(t, unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF, 1<<20))
	var sent []time.Time
	var got []arrival
	quit, done := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-quit:
				return
			case <-tick.C:
			}
			f := from.datagram(to, fmt.Sprintf("%s#%06d", name, len(sent)))
			sent = append(sent, time.Now())
			if _, err := unix.Write(out, f); err != nil {
				t.Errorf("%s: %v", name, err)
				return
			}
		}
	})
	var rg sync.WaitGroup
	rg.Go(func() {
		buf := make([]byte, 2048)
		for {
			n, _, err := unix.Recvfrom(fd, buf, 0)
			if err != nil {
				select {
				case <-done:
					return
				default:
					continue
				}
			}
			if _, num, ok := bytes.Cut(buf[:n], []byte(name+"#")); ok && len(num) >= 6 {
				i, _ := strconv.Atoi(string(num[:6]))
				got = append(got, arrival{i, time.Now()})
			}
		}
	})
	return func() ([]time.Time, []arrival) {
		close(quit)
		wg.Wait()
		time.Sleep(100 * time.Millisecond)
		close(done)
		rg.Wait()
		return sent, got
	}
}

// TestUpgradeKeepsRoutedSenders: a host whose devices an agent without the
// source check made, or whose agent restarts, keeps its devices, and a routed
// sender loses no frame while the agent adopts them, writes the entries and
// turns the check on; before, the old copy at an unrouted VTEP is still
// heard, afterwards not. Adopting alone turns nothing on: the entries may be
// out of date until the fabric is synced.
func TestUpgradeKeepsRoutedSenders(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 3)
	oldHost, peerHost, newHost := hosts[0], hosts[1], hosts[2]
	const mac, ip = "02:ec:00:00:00:01", "10.1.0.5"
	old := addGuest(t, oldHost.pid, 100, "old", mac, ip, true)
	peer := addGuest(t, peerHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", true)
	next := addGuest(t, newHost.pid, 100, "new", mac, ip, true)
	late := addGuest(t, newHost.pid, 100, "late", "02:ec:00:00:00:03", "10.1.0.7", true)
	oldHost.program(t, []Local{{MAC: mac, Tap: "old", Active: true, Epoch: 1}}, macip(peer, peerHost, 1), floods(peerHost))
	newHost.program(t, []Local{{MAC: mac, Tap: "new", Active: true, Epoch: 2}, {MAC: late.mac, Tap: "late", Active: true, Epoch: 1}}, macip(peer, peerHost, 1), floods(peerHost))
	local := []Local{{MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}
	peerHost.program(t, local, macip(next, newHost, 2))
	peerHost.uncheck(t)
	wantReaches(t, old, peer, true, "before the upgrade")

	index := func() (is [2]int) {
		in(t, peerHost.pid, func() {
			for i, n := range []string{VXLANName(100), BridgeName(100)} {
				l, err := netlink.LinkByName(n)
				must(t, err)
				is[i] = l.Attrs().Index
			}
		})
		return is
	}
	before := index()
	adopt := func() {
		in(t, peerHost.pid, func() { must(t, Netlink{}.EnsureVNI(100, "", peerHost.vtep, 1450)) })
	}
	for _, step := range []string{"upgrade", "restart"} {
		// late's route came while no agent ran: its entry is still missing.
		stops := map[string]func() ([]time.Time, []arrival){"new": stream(t, next, peer, "new")}
		if step == "upgrade" {
			stops["late"] = stream(t, late, peer, "late")
		}
		time.Sleep(200 * time.Millisecond)
		adopt()
		if step == "upgrade" {
			wantReaches(t, old, peer, true, "adopted, not synced yet")
		}
		time.Sleep(100 * time.Millisecond)
		peerHost.program(t, local, macip(next, newHost, 2), macip(late, newHost, 1))
		time.Sleep(200 * time.Millisecond)
		for name, stop := range stops {
			sent, got := stop()
			t.Logf("%s: %d of %d frames of %s arrived", step, len(got), len(sent), name)
			if len(sent) < 100 || len(got) != len(sent) {
				t.Errorf("%s: %d of %d frames of the routed sender %s arrived, want all", step, len(got), len(sent), name)
			}
		}
		if after := index(); after != before {
			t.Errorf("%s: the devices were made again: %v, now %v", step, before, after)
		}
		in(t, peerHost.pid, func() {
			if fdb, err := (Netlink{}).ReadFDB(100); err != nil || !fdb.Checked {
				t.Errorf("%s: the source check is off: %+v, %v", step, fdb, err)
			}
		})
		wantReaches(t, old, peer, false, "after the "+step)
	}
}

// TestSwitchOfALiveMigration measures, at a third host that follows the
// fabric over BGP, how the switch of a migration looks with the source check
// and without (as before it): from the promotion on, how long the target's
// frames are dropped there, and how long the source's are still taken. Both
// ends send all the time, which a real source, paused before its target
// runs, does not.
func TestSwitchOfALiveMigration(t *testing.T) {
	userns.Require(t)
	hosts := fabricOf(t, 3)
	srcHost, peerHost, dstHost := hosts[0], hosts[1], hosts[2]
	const mac, ip = "02:ec:00:00:00:01", "10.1.0.5"
	src := addGuest(t, srcHost.pid, 100, "src", mac, ip, true)
	peer := addGuest(t, peerHost.pid, 100, "peer", "02:ec:00:00:00:02", "10.1.0.6", true)
	dst := addGuest(t, dstHost.pid, 100, "dst", mac, ip, true)
	for _, h := range []*vhost{srcHost, dstHost} {
		h.program(t, []Local{{MAC: mac, Tap: map[*vhost]string{srcHost: "src", dstHost: "dst"}[h], Active: true, Epoch: 1}}, macip(peer, peerHost, 1), floods(peerHost))
	}
	local := []Local{{MAC: peer.mac, Tap: "peer", Active: true, Epoch: 1}}
	backendAddr := bgptest.Loopback(t)
	_, reflector := bgptest.RR(t, backendAddr)
	backend := bgptest.Speaker(t, speaker.Config{RouterID: backendAddr, LocalAddress: backendAddr, RRs: []string{reflector}, OriginateOnly: true})
	hostAddr := bgptest.Loopback(t)
	follower := bgptest.Speaker(t, speaker.Config{RouterID: hostAddr, LocalAddress: hostAddr, RRs: []string{reflector}, ReceiveOnly: true})
	kick := make(chan struct{}, 1)
	must(t, follower.Watch(t.Context(), func() {
		select {
		case kick <- struct{}{}:
		default:
		}
	}))
	// Until the session with the reflector is there, reading the routes may fail:
	// it began meanwhile (ErrSessionChanged).
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if synced, err := follower.Synced(t.Context()); err == nil && synced {
			break
		} else if time.Now().After(end) {
			t.Fatalf("the follower is not synced: %v", err)
		}
	}
	follow := func(checked bool, until func(FDB) bool) time.Time {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); {
			select {
			case <-kick:
			case <-time.After(20 * time.Millisecond):
			}
			rs, err := follower.Routes(t.Context())
			must(t, err)
			want := Desired(peerHost.vtep, map[uint32][]Local{100: local}, rs)[100]
			want.Checked = checked
			in(t, peerHost.pid, func() {
				have, err := Netlink{}.ReadFDB(100)
				must(t, err)
				must(t, Netlink{}.WriteFDB(100, have, want))
			})
			if until(want) {
				return time.Now()
			}
		}
		t.Fatal("the routes did not arrive")
		return time.Time{}
	}
	at := func(h *vhost) func(FDB) bool {
		return func(f FDB) bool { return f.Unicast[mac] == h.vtep.String() }
	}
	var epoch uint32
	for _, checked := range []bool{false, true} {
		name := map[bool]string{false: "without the check", true: "with the check"}[checked]
		var drops, tails []time.Duration
		var dropped int
		for range 5 {
			epoch += 2
			source, target := macip(src, srcHost, epoch), macip(dst, dstHost, epoch+1)
			target.LocalPref = routes.PrefTarget
			must(t, backend.Sync(context.Background(), []routes.Route{source}))
			must(t, backend.Sync(context.Background(), []routes.Route{source, target}))
			follow(checked, at(srcHost))
			if !checked {
				peerHost.uncheck(t)
			}
			stopSrc, stopDst := stream(t, src, peer, "src"), stream(t, dst, peer, "dst")
			time.Sleep(50 * time.Millisecond)
			promoted := target
			promoted.LocalPref = routes.PrefActive
			begin := time.Now()
			must(t, backend.Sync(context.Background(), []routes.Route{promoted}))
			applied := follow(checked, at(dstHost))
			time.Sleep(50 * time.Millisecond)
			sentSrc, fromSrc := stopSrc()
			sent, fromDst := stopDst()
			// The target's first frame taken after the promotion, and how many
			// before it were not.
			arrived := map[int]time.Time{}
			for _, a := range fromDst {
				arrived[a.n] = a.at
			}
			var first time.Duration
			for i, s := range sent {
				if s.Before(begin) {
					continue
				}
				if _, ok := arrived[i]; ok {
					if first == 0 {
						first = s.Sub(begin)
					}
				} else {
					dropped++
					if s.After(applied) {
						t.Errorf("%s: a frame of the target's was dropped %s after its promotion was applied", name, s.Sub(applied))
					}
				}
			}
			if first == 0 {
				t.Fatalf("%s: no frame of the target's arrived after its promotion", name)
			}
			drops = append(drops, first)
			var tail time.Duration
			for _, a := range fromSrc {
				tail = max(tail, a.at.Sub(begin))
				if s := sentSrc[a.n]; checked && s.After(applied) {
					t.Errorf("%s: a frame the source sent %s after the promotion was applied was taken", name, s.Sub(applied))
				}
			}
			tails = append(tails, tail)
		}
		t.Logf("%s, 5 promotions, a frame each ms: %d frames of the target's dropped after the promotion; its first was taken after %v; the source's last after %v", name, dropped, drops, tails)
	}
}
