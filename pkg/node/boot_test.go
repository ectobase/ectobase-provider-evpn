// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/insomniacslk/dhcp/dhcpv4"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
)

// envAgent makes the test binary an agent process on the state directory it
// names (agentProcess).
const envAgent = "ECTOBASE_EVPN_TEST_AGENT"

// agentProcess is an agent that attaches and detaches without end, so that a
// kill hits it in a write of node.json.
func agentProcess(dir string) int {
	n, err := New(Config{VTEP: vtep, StateDir: dir, Dataplane: dataplane.Netlink{}, TapQueues: 2, Log: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println("ready")
	for i := 0; ; i++ {
		id := fmt.Sprintf("p%d-%d", os.Getpid(), i)
		req := attachVNI(id, 9, id)
		withMAC(req, fmt.Sprintf("02:ec:%02x:%02x:%02x:%02x", byte(os.Getpid()>>8), byte(os.Getpid()), byte(i>>8), byte(i)))
		if _, err := n.Attach(context.Background(), req); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if _, err := n.Detach(context.Background(), detachOf(id, id)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
}

// cleanDevices removes every device of the agent when the test ends.
func cleanDevices(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		dp := dataplane.Netlink{}
		taps, vnis, _ := devices(dp)
		for _, tap := range taps {
			_ = dp.DeleteTap(tap)
		}
		for _, vni := range vnis {
			_ = dp.DeleteVNI(vni)
		}
	})
}

// guest is a VM's side of a tap.
type guest struct {
	f   *os.File
	mac net.HardwareAddr
}

const vnetHdr = 10 // before each frame of a tap with IFF_VNET_HDR

func newGuest(t *testing.T, tap, mac string) *guest {
	t.Helper()
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	must(t, err)
	ifr, err := unix.NewIfreq(tap)
	must(t, err)
	ifr.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR | unix.IFF_MULTI_QUEUE)
	must(t, unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr))
	hw, err := net.ParseMAC(mac)
	must(t, err)
	g := &guest{f: os.NewFile(uintptr(fd), tap), mac: hw}
	t.Cleanup(func() { _ = g.f.Close() })
	return g
}

// send sends an IPv4 UDP packet.
func (g *guest) send(to net.HardwareAddr, src, dst netip.Addr, sport, dport uint16, payload []byte) error {
	b := make([]byte, vnetHdr, vnetHdr+42+len(payload))
	b = append(append(append(b, to...), g.mac...), 0x08, 0x00)
	ip := []byte{0x45, 0, 0, 0, 0, 0, 0, 0, 64, unix.IPPROTO_UDP, 0, 0}
	binary.BigEndian.PutUint16(ip[2:], uint16(28+len(payload)))
	ip = append(append(ip, src.AsSlice()...), dst.AsSlice()...)
	var sum uint32
	for i := 0; i < len(ip); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(ip[i:]))
	}
	for sum > 0xffff {
		sum = sum>>16 + sum&0xffff
	}
	binary.BigEndian.PutUint16(ip[10:], ^uint16(sum))
	b = append(b, ip...)
	b = binary.BigEndian.AppendUint16(b, sport)
	b = binary.BigEndian.AppendUint16(b, dport)
	b = binary.BigEndian.AppendUint16(b, uint16(8+len(payload)))
	b = append(append(b, 0, 0), payload...)
	_, err := g.f.Write(b)
	return err
}

// receive returns the payload of the next UDP packet to dport.
func (g *guest) receive(dport uint16, wait time.Duration) ([]byte, error) {
	_ = g.f.SetReadDeadline(time.Now().Add(wait))
	b := make([]byte, 4096)
	for {
		n, err := g.f.Read(b)
		if err != nil {
			return nil, err
		}
		if p := b[vnetHdr:n]; len(p) >= 42 && p[12] == 8 && p[13] == 0 && p[23] == unix.IPPROTO_UDP && binary.BigEndian.Uint16(p[36:]) == dport {
			return slices.Clone(p[42:]), nil
		}
	}
}

// getsItsLease checks that the guest gets a DHCP offer of ip.
func (g *guest) getsItsLease(t *testing.T, ip string) {
	t.Helper()
	req, err := dhcpv4.NewDiscovery(g.mac)
	must(t, err)
	for range 20 {
		must(t, g.send(net.HardwareAddr{255, 255, 255, 255, 255, 255}, netip.IPv4Unspecified(), netip.MustParseAddr("255.255.255.255"), 68, 67, req.ToBytes()))
		b, err := g.receive(68, 500*time.Millisecond)
		if err != nil {
			continue
		}
		if offer, err := dhcpv4.FromBytes(b); err == nil && offer.MessageType() == dhcpv4.MessageTypeOffer && offer.YourIPAddr.String() == ip {
			return
		}
	}
	t.Fatalf("no DHCP offer of %s", ip)
}

// stream sends numbered packets from one guest to another each millisecond.
type stream struct {
	sent, got atomic.Uint64
	stop      func()
}

func newStream(t *testing.T, from, to *guest) *stream {
	t.Helper()
	s, done := &stream{}, make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			if _, err := to.receive(4000, 200*time.Millisecond); err == nil {
				s.got.Add(1)
				continue
			}
			select {
			case <-done:
				return
			default:
			}
		}
	})
	sending := make(chan struct{})
	wg.Go(func() {
		defer close(sending)
		for {
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
			if err := from.send(to.mac, netip.MustParseAddr(gctx.IP), netip.MustParseAddr("10.1.0.77"), 4000, 4000, make([]byte, 32)); err != nil {
				t.Errorf("sending: %v", err)
				return
			}
			s.sent.Add(1)
		}
	})
	s.stop = sync.OnceFunc(func() { close(done); wg.Wait() })
	t.Cleanup(s.stop)
	return s
}

// running are two attachments of VNI 7 whose taps guests have open, and what the
// kernel has for them.
type running struct {
	names   []string
	indexes []int
	fdb     dataplane.FDB
	a, b    *guest
	traffic *stream
}

const macA, macB = "02:ec:00:00:07:01", "02:ec:00:00:07:02"

func startGuests(t *testing.T, n *Node) *running {
	t.Helper()
	dp := dataplane.Netlink{}
	for id, mac := range map[string]string{"a": macA, "b": macB} {
		req := attachVNI(id, 7, "m-"+id)
		withMAC(req, mac)
		_, err := n.Attach(context.Background(), req)
		must(t, err)
	}
	// An entry that the fabric's routes called for.
	have, err := dp.ReadFDB(7)
	must(t, err)
	want := dataplane.FDB{Flood: []string{"192.0.2.9"}, Unicast: map[string]string{"02:ec:00:00:07:09": "192.0.2.9"},
		Ports: map[string]string{macA: TapName("a"), macB: TapName("b"), "02:ec:00:00:07:09": dataplane.VXLANName(7)}, Neigh: map[string]string{"10.1.0.9": "02:ec:00:00:07:09"}, Checked: true}
	must(t, dp.WriteFDB(7, have, want))
	r := &running{names: []string{TapName("a"), TapName("b"), dataplane.BridgeName(7), dataplane.VXLANName(7)}}
	r.indexes = indexes(t, r.names...)
	r.fdb, err = dp.ReadFDB(7)
	must(t, err)
	r.a, r.b = newGuest(t, TapName("a"), macA), newGuest(t, TapName("b"), macB)
	deadline := time.Now().Add(10 * time.Second)
	for {
		must(t, r.a.send(r.b.mac, netip.MustParseAddr(gctx.IP), netip.MustParseAddr("10.1.0.77"), 4001, 4001, []byte("x")))
		if _, err := r.b.receive(4001, 50*time.Millisecond); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the guests cannot reach each other")
		}
	}
	r.traffic = newStream(t, r.a, r.b)
	return r
}

// expect checks that nothing of the guests was made again, removed or changed.
func (r *running) expect(t *testing.T, when string) {
	t.Helper()
	if got := indexes(t, r.names...); !slices.Equal(got, r.indexes) {
		t.Fatalf("%s: %v were %v, now %v", when, r.names, r.indexes, got)
	}
	if got, err := (dataplane.Netlink{}).ReadFDB(7); err != nil || !reflect.DeepEqual(got, r.fdb) {
		t.Fatalf("%s: the forwarding entries were %+v, now %+v (%v)", when, r.fdb, got, err)
	}
}

// expectNoGap ends the traffic and checks that every packet arrived.
func (r *running) expectNoGap(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); r.traffic.sent.Load() < 100 && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	r.traffic.stop()
	if sent, got := r.traffic.sent.Load(), r.traffic.got.Load(); sent < 100 || got != sent {
		t.Fatalf("%d of %d packets between the guests arrived", got, sent)
	}
}

// startReal starts an agent with its real DHCP servers.
func startReal(t *testing.T, dir string) *Node {
	t.Helper()
	n, err := New(Config{VTEP: vtep, StateDir: dir, Dataplane: dataplane.Netlink{}, TapQueues: 2})
	must(t, err)
	t.Cleanup(n.Close)
	return n
}

func recordedBoot(t *testing.T, dir string) string {
	t.Helper()
	st, err := loadState(dir)
	must(t, err)
	return st.Boot
}

// TestAnAgentRestartKeepsRunningGuests: the agent is started again within one
// boot, after an orderly end, and after kills while it writes node.json. The
// guests' devices and forwarding entries stay, no packet between them is lost,
// and they get their leases.
func TestAnAgentRestartKeepsRunningGuests(t *testing.T) {
	userns.Require(t)
	cleanDevices(t)
	dir := t.TempDir()
	n := startReal(t, dir)
	r := startGuests(t, n)
	n.Close()
	n = startReal(t, dir)
	r.expect(t, "after an orderly restart")
	n.Close()
	for i := range 10 {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), envAgent+"="+dir)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		must(t, err)
		must(t, cmd.Start())
		line, _ := bufio.NewReader(out).ReadString('\n')
		time.Sleep(time.Duration(5+7*i) * time.Millisecond)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if line != "ready\n" || stderr.Len() > 0 {
			t.Fatalf("agent process %d: %q, %s", i, line, stderr.String())
		}
		r.expect(t, fmt.Sprintf("after kill %d", i))
	}
	// A write that was cut off.
	must(t, os.WriteFile(filepath.Join(dir, temporary+"1"), []byte(`{"version":1,"att`), 0o600))
	n = startReal(t, dir)
	must(t, n.Repair())
	r.expect(t, "after the last restart")
	if got := len(n.Locals()[7]); got != 2 {
		t.Fatalf("%d local attachments of VNI 7, want 2", got)
	}
	r.expectNoGap(t)
	r.a.getsItsLease(t, gctx.IP)
	r.b.getsItsLease(t, gctx.IP)
}

// TestAnUpdateKeepsRunningGuests: a node.json without a boot id, of an earlier
// version, is kept, and has the boot id from then on.
func TestAnUpdateKeepsRunningGuests(t *testing.T) {
	userns.Require(t)
	cleanDevices(t)
	dir := t.TempDir()
	n := startReal(t, dir)
	r := startGuests(t, n)
	_, err := n.Detach(context.Background(), detachOf("gone", "m-gone"))
	must(t, err)
	n.Close()
	path := filepath.Join(dir, "node.json")
	b, err := os.ReadFile(path)
	must(t, err)
	var file map[string]any
	must(t, json.Unmarshal(b, &file))
	delete(file, "boot")
	b, err = json.Marshal(file)
	must(t, err)
	must(t, os.WriteFile(path, b, 0o600))

	n = startReal(t, dir)
	r.expect(t, "after the update")
	want, err := bootID()
	must(t, err)
	if got := recordedBoot(t, dir); got != want || got == "" {
		t.Fatalf("node.json has boot id %q, want %q", got, want)
	}
	if _, err := n.Attach(context.Background(), attachVNI("gone", 7, "m-gone")); err == nil {
		t.Error("the update forgot what was detached")
	}
	n.Close()
	n = startReal(t, dir)
	must(t, n.Repair())
	r.expect(t, "after another restart")
	r.expectNoGap(t)
	r.a.getsItsLease(t, gctx.IP)
}

// TestARebootEmptiesTheRecord: after a reboot the agent makes no device and
// remembers nothing. A Detach of an earlier attachment is OK, and a new Attach
// works.
func TestARebootEmptiesTheRecord(t *testing.T) {
	userns.Require(t)
	cleanDevices(t)
	dir, dp := t.TempDir(), dataplane.Netlink{}
	n, _ := newNode(t, dir, dp)
	for id, vni := range map[string]uint32{"old1": 7, "old2": 8} {
		_, err := n.Attach(context.Background(), attachVNI(id, vni, "m-"+id))
		must(t, err)
	}
	_, err := n.Detach(context.Background(), detachOf("released", "m-released"))
	must(t, err)
	n.Close()
	// What a reboot does.
	for id, vni := range map[string]uint32{"old1": 7, "old2": 8} {
		must(t, dp.DeleteTap(TapName(id)))
		must(t, dp.DeleteVNI(vni))
	}
	reboot := func() (*Node, *fakeDHCP) {
		t.Helper()
		d := &fakeDHCP{running: map[string]dhcpd.Lease{}}
		// The host may have another address after a reboot.
		n, err := New(Config{VTEP: netip.MustParseAddr("192.0.2.8"), StateDir: dir, Dataplane: dp, DHCP: d.serve, BootID: func() (string, error) { return "boot-2", nil }})
		must(t, err)
		t.Cleanup(n.Close)
		return n, d
	}
	n, d := reboot()
	must(t, n.Repair())
	expectDevices(t, dp, "after the reboot", nil)
	if len(d.taps()) != 0 || len(n.Locals()) != 0 {
		t.Fatalf("after the reboot: DHCP on %v, local entries %v", d.taps(), n.Locals())
	}
	st, err := loadState(dir)
	must(t, err)
	if len(st.Attachments)+len(st.Released)+len(st.Subjects) != 0 || st.Boot != "boot-2" {
		t.Fatalf("node.json after the reboot: %+v", st)
	}
	for range 2 {
		_, err = n.Detach(context.Background(), detachOf("old1", "m-old1"))
		must(t, err)
	}
	expectDevices(t, dp, "after the Detach", nil)
	_, err = n.Attach(context.Background(), attachVNI("new", 7, "m-old1"))
	must(t, err)
	n.Close()
	n, d = reboot() // the agent only
	expectDevices(t, dp, "after a restart in the new boot", []string{TapName("new")}, 7)
	if !slices.Equal(d.taps(), []string{TapName("new")}) || len(n.Locals()) != 1 {
		t.Fatalf("after a restart in the new boot: DHCP on %v, local entries %v", d.taps(), n.Locals())
	}
}

// noList is a dataplane that cannot list its taps.
type noList struct{ *dataplane.Fake }

func (noList) Taps() ([]string, error) { return nil, errors.New("no answer") }

// TestTheRecordIsKeptInDoubt: node.json is kept, and its devices made, unless the
// host was certainly rebooted.
func TestTheRecordIsKeptInDoubt(t *testing.T) {
	boot := func(id string) func() (string, error) { return func() (string, error) { return id, nil } }
	for name, c := range map[string]struct {
		written, now func() (string, error)
		dp           func(attached *dataplane.Fake) dataplane.Dataplane
		boot         string
		loud         bool
	}{
		"the same boot":        {boot("1"), boot("1"), func(*dataplane.Fake) dataplane.Dataplane { return dataplane.NewFake() }, "1", false},
		"no boot id recorded":  {func() (string, error) { return "", errors.New("no /proc") }, boot("2"), func(*dataplane.Fake) dataplane.Dataplane { return dataplane.NewFake() }, "2", false},
		"an unreadable one":    {boot("1"), func() (string, error) { return "", errors.New("no /proc") }, func(*dataplane.Fake) dataplane.Dataplane { return dataplane.NewFake() }, "1", true},
		"an empty one":         {boot("1"), boot(""), func(*dataplane.Fake) dataplane.Dataplane { return dataplane.NewFake() }, "1", true},
		"a device is left":     {boot("1"), boot("2"), func(dp *dataplane.Fake) dataplane.Dataplane { return dp }, "2", true},
		"no answer on devices": {boot("1"), boot("2"), func(*dataplane.Fake) dataplane.Dataplane { return noList{dataplane.NewFake()} }, "2", true},
	} {
		t.Run(name, func(t *testing.T) {
			dir, dp := t.TempDir(), dataplane.NewFake()
			var logs bytes.Buffer
			start := func(dp dataplane.Dataplane, boot func() (string, error)) *Node {
				t.Helper()
				n, err := New(Config{VTEP: vtep, StateDir: dir, Dataplane: dp, DHCP: (&fakeDHCP{running: map[string]dhcpd.Lease{}}).serve, BootID: boot, Log: slog.New(slog.NewTextHandler(&logs, nil))})
				must(t, err)
				t.Cleanup(n.Close)
				return n
			}
			n := start(dp, c.written)
			_, err := n.Attach(context.Background(), attachVNI("a", 7, "m1"))
			must(t, err)
			_, err = n.Detach(context.Background(), detachOf("gone", "m2"))
			must(t, err)
			n.Close()
			logs.Reset()
			next := c.dp(dp)
			n = start(next, c.now)
			if vnis, _ := next.VNIs(); !slices.Equal(vnis, []uint32{7}) || len(n.Locals()[7]) != 1 {
				t.Errorf("VNIs %v, local entries %v", vnis, n.Locals())
			}
			if _, err := n.Attach(context.Background(), attachVNI("gone", 7, "m2")); err == nil {
				t.Error("what was detached is forgotten")
			}
			if got := recordedBoot(t, dir); got != c.boot {
				t.Errorf("node.json has boot %q, want %q", got, c.boot)
			}
			if loud := strings.Contains(logs.String(), "keeping what node.json has"); loud != c.loud {
				t.Errorf("said loudly: %v, want %v:\n%s", loud, c.loud, logs.String())
			}
		})
	}
}
