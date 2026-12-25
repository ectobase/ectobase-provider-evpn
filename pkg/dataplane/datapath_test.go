// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// netnsProc starts a process in a new network namespace (inside the test's
// user namespace) that holds it until the test ends, and returns its pid.
func netnsProc(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("unshare", "--net", "sleep", "600")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	// The process enters its namespace after it started: wait for it, or
	// its namespace would be the test's own.
	ours, _ := os.Readlink("/proc/self/ns/net")
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if theirs, err := os.Readlink(fmt.Sprintf("/proc/%d/ns/net", cmd.Process.Pid)); err == nil && theirs != ours {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the namespace process did not enter its namespace")
		}
	}
	return cmd.Process.Pid
}

// in runs fn with the calling OS thread in pid's network namespace.
func in(t *testing.T, pid int, fn func()) {
	t.Helper()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	orig, err := netns.Get()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = orig.Close() }()
	ns, err := netns.GetFromPid(pid)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ns.Close() }()
	if err := netns.Set(ns); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = netns.Set(orig) }()
	fn()
}

func run(t *testing.T, pid int, args ...string) (string, error) {
	t.Helper()
	out, err := exec.Command("nsenter", append([]string{"-t", strconv.Itoa(pid), "-n", "--preserve-credentials"}, args...)...).CombinedOutput()
	return string(out), err
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// TestTwoVTEPs: two hosts (network namespaces) joined by a veth underlay,
// each with a guest (a namespace behind a veth on the bridge), programmed by
// this package from the routes the agent would hold: the guests ping each
// other; with the flood entries gone they still do (the bridges answer ARP
// from their neighbour entries); with the remote MAC's route withdrawn they
// do not, although the flood entries are back: unknown unicast is not
// flooded into the fabric.
func TestTwoVTEPs(t *testing.T) {
	userns.Require(t)
	type host struct {
		pid, guest int
		vtep       netip.Addr
		mac, ip    string
	}
	hosts := []*host{
		{pid: netnsProc(t), guest: netnsProc(t), vtep: netip.MustParseAddr("192.0.2.1"), mac: "02:ec:00:00:00:01", ip: "10.1.0.5"},
		{pid: netnsProc(t), guest: netnsProc(t), vtep: netip.MustParseAddr("192.0.2.2"), mac: "02:ec:00:00:00:02", ip: "10.1.0.6"},
	}
	must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "u0"}, PeerName: "u1"}))
	for i, h := range hosts {
		u, _ := netlink.LinkByName("u" + strconv.Itoa(i))
		must(t, netlink.LinkSetNsPid(u, h.pid))
	}
	for i, h := range hosts {
		in(t, h.pid, func() {
			u, _ := netlink.LinkByName("u" + strconv.Itoa(i))
			must(t, netlink.AddrAdd(u, &netlink.Addr{IPNet: &net.IPNet{IP: h.vtep.AsSlice(), Mask: net.CIDRMask(24, 32)}}))
			must(t, netlink.LinkSetUp(u))
			must(t, Netlink{}.EnsureVNI(100, "", h.vtep, 1450))
			must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "g", MTU: 1450}, PeerName: "eth0"}))
			g, _ := netlink.LinkByName("g")
			br, _ := netlink.LinkByName(BridgeName(100))
			must(t, netlink.LinkSetMaster(g, br))
			must(t, netlink.LinkSetUp(g))
			e, _ := netlink.LinkByName("eth0")
			must(t, netlink.LinkSetNsPid(e, h.guest))
		})
		for _, c := range [][]string{{"ip", "link", "set", "eth0", "address", h.mac}, {"ip", "addr", "add", h.ip + "/24", "dev", "eth0"}, {"ip", "link", "set", "eth0", "up"}} {
			if out, err := run(t, h.guest, c...); err != nil {
				t.Fatalf("%v: %v: %s", c, err, out)
			}
		}
	}
	// What the backend originates for both guests.
	var rs []routes.Route
	for _, h := range hosts {
		rs = append(rs, routes.Route{Kind: routes.MACIP, VNI: 100, Node: h.vtep.String(), MAC: h.mac, IP: h.ip, LocalPref: routes.PrefActive, Epoch: 1},
			routes.Route{Kind: routes.IMET, VNI: 100, Node: h.vtep.String()})
	}
	program := func(h *host, rs []routes.Route) {
		in(t, h.pid, func() {
			want := Desired(h.vtep, map[uint32][]Local{100: {{MAC: h.mac, Tap: "g", Active: true, Epoch: 1}}}, rs)[100]
			have, err := Netlink{}.ReadFDB(100)
			must(t, err)
			must(t, Netlink{}.WriteFDB(100, have, want))
		})
	}
	ping := func() error {
		_, _ = run(t, hosts[0].guest, "ip", "neigh", "flush", "all")
		_, _ = run(t, hosts[1].guest, "ip", "neigh", "flush", "all")
		out, err := run(t, hosts[0].guest, "ping", "-c", "3", "-i", "0.2", "-W", "1", hosts[1].ip)
		if err != nil {
			return &pingError{out}
		}
		return nil
	}
	for _, h := range hosts {
		program(h, rs)
	}
	if err := ping(); err != nil {
		t.Fatalf("ping across the VTEPs: %v", err)
	}
	var noFlood []routes.Route
	for _, r := range rs {
		if r.Kind == routes.MACIP {
			noFlood = append(noFlood, r)
		}
	}
	for _, h := range hosts {
		program(h, noFlood)
	}
	if err := ping(); err != nil {
		t.Fatalf("ping without flood entries (ARP answered by the bridges): %v", err)
	}
	// hostB's MAC withdrawn, as after a Fence; the flood entries stay.
	var fenced []routes.Route
	for _, r := range rs {
		if r.Kind == routes.IMET || r.Node != hosts[1].vtep.String() {
			fenced = append(fenced, r)
		}
	}
	program(hosts[0], fenced)
	if err := ping(); err == nil {
		t.Fatal("the guests still reach each other with hostB's MAC withdrawn")
	}
}

type pingError struct{ out string }

func (e *pingError) Error() string { return "ping failed: " + strings.TrimSpace(e.out) }
