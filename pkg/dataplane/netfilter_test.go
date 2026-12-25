// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// callIPTables turns br_netfilter's bridge-nf-call-iptables on in host's
// namespace (it is per namespace), as on a Kubernetes node: every frame
// any bridge forwards then passes the host's IPv4 hooks. It skips the test
// when br_netfilter is not loaded (modprobe br_netfilter).
func callIPTables(t *testing.T, host int) {
	t.Helper()
	in(t, host, func() {
		err := sysctl(DefaultSysctlDir, "bridge/bridge-nf-call-iptables", "1")
		if errors.Is(err, fs.ErrNotExist) {
			t.Skip("br_netfilter is not loaded: modprobe br_netfilter")
		}
		must(t, err)
	})
}

// masquerade gives host a NAT rule of family (IPv4 or IPv6) that
// masquerades whatever leaves it, as kindnet's masquerade agent does for
// every destination outside the cluster's networks.
func masquerade(t *testing.T, host int, family nftables.TableFamily) {
	t.Helper()
	in(t, host, func() {
		c, err := nftables.New()
		must(t, err)
		tbl := c.AddTable(&nftables.Table{Family: family, Name: "host-nat"})
		ch := c.AddChain(&nftables.Chain{Name: "postrouting", Table: tbl, Type: nftables.ChainTypeNAT,
			Hooknum: nftables.ChainHookPostrouting, Priority: nftables.ChainPriorityNATSource})
		c.AddRule(&nftables.Rule{Table: tbl, Chain: ch, Exprs: []expr.Any{&expr.Masq{}}})
		must(t, c.Flush())
	})
}

// sourceAt sends UDP datagrams from one guest to another's IPv4 address
// and returns the source address they arrive with; "" when none arrives.
func sourceAt(t *testing.T, from, to *guest) string {
	t.Helper()
	return sourceOf(t, from.pid, to.pid, netip.MustParseAddr(to.ip))
}

// sourceOf sends UDP datagrams from the guest in namespace from to dst
// (IPv4 or IPv6), which the guest in namespace to has, and returns the
// source address they arrive with; "" when none arrives.
func sourceOf(t *testing.T, from, to int, dst netip.Addr) string {
	t.Helper()
	marker := "ectobase-netfilter-test"
	fd := capture(t, to, "eth0")
	in(t, from, func() {
		family, sa := unix.AF_INET6, unix.Sockaddr(&unix.SockaddrInet6{Port: 9999, Addr: dst.As16()})
		if dst.Is4() {
			family, sa = unix.AF_INET, &unix.SockaddrInet4{Port: 9999, Addr: dst.As4()}
		}
		s, err := unix.Socket(family, unix.SOCK_DGRAM, 0)
		must(t, err)
		defer func() { _ = unix.Close(s) }()
		for range 3 {
			_ = unix.Sendto(s, []byte(marker), 0, sa)
			time.Sleep(100 * time.Millisecond)
		}
	})
	for _, f := range frames(fd, 300*time.Millisecond) {
		if !strings.Contains(string(f), marker) || len(f) < 54 {
			continue
		}
		switch {
		case f[12] == 0x08 && f[13] == 0x00:
			return net.IP(f[26:30]).String()
		case f[12] == 0x86 && f[13] == 0xdd:
			return net.IP(f[22:38]).String()
		}
	}
	return ""
}

// flows returns the flows of host's conntrack table (IPv4 and IPv6) that
// keep accepts.
func flows(t *testing.T, host int, keep func(*netlink.ConntrackFlow) bool) []string {
	t.Helper()
	var out []string
	in(t, host, func() {
		for _, family := range []netlink.InetFamily{netlink.FAMILY_V4, netlink.FAMILY_V6} {
			fs, err := netlink.ConntrackTableList(netlink.ConntrackTable, family)
			must(t, err)
			for _, f := range fs {
				if keep(f) {
					out = append(out, f.String())
				}
			}
		}
	})
	return out
}

// tracked returns the flows of host's conntrack table from or to any of
// the addresses.
func tracked(t *testing.T, host int, ips ...string) []string {
	t.Helper()
	return flows(t, host, func(f *netlink.ConntrackFlow) bool {
		return slices.Contains(ips, f.Forward.SrcIP.String()) || slices.Contains(ips, f.Forward.DstIP.String())
	})
}

// TestHostNetfilterLeavesTenantsAlone: on hosts whose br_netfilter calls
// iptables for every bridge (bridge-nf-call-iptables 1, as Kubernetes
// nodes have it) and whose NAT masquerades whatever leaves them, guests
// on a VNI keep their source addresses, on one bridge and across the
// VXLAN devices, and the hosts' conntrack holds none of their flows; the
// guests of another bridge on the same host are still masqueraded and
// tracked: the host's own bridges are left as they were.
func TestHostNetfilterLeavesTenantsAlone(t *testing.T) {
	userns.Require(t)
	a, b := netnsProc(t), netnsProc(t)
	vteps := []netip.Addr{netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")}
	must(t, netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "u0"}, PeerName: "u1"}))
	for i, h := range []int{a, b} {
		callIPTables(t, h)
		u, _ := netlink.LinkByName("u" + strconv.Itoa(i))
		must(t, netlink.LinkSetNsPid(u, h))
		in(t, h, func() {
			u, _ := netlink.LinkByName("u" + strconv.Itoa(i))
			must(t, netlink.AddrAdd(u, &netlink.Addr{IPNet: &net.IPNet{IP: vteps[i].AsSlice(), Mask: net.CIDRMask(24, 32)}}))
			must(t, netlink.LinkSetUp(u))
			must(t, Netlink{}.EnsureVNI(100, "", vteps[i], 1450))
		})
		masquerade(t, h, nftables.TableFamilyIPv4)
	}
	v := addGuest(t, a, 100, "gv", "02:ec:00:00:00:05", "10.1.0.5", true)
	w := addGuest(t, a, 100, "gw", "02:ec:00:00:00:06", "10.1.0.6", true)
	r := addGuest(t, b, 100, "gr", "02:ec:00:00:00:07", "10.1.0.7", true)
	route := func(node netip.Addr, g *guest) routes.Route {
		return routes.Route{Kind: routes.MACIP, VNI: 100, Node: node.String(), MAC: g.mac, IP: g.ip, LocalPref: routes.PrefActive, Epoch: 1}
	}
	rs := []routes.Route{route(vteps[0], v), route(vteps[0], w), route(vteps[1], r),
		{Kind: routes.IMET, VNI: 100, Node: vteps[0].String()}, {Kind: routes.IMET, VNI: 100, Node: vteps[1].String()}}
	for i, h := range []int{a, b} {
		in(t, h, func() {
			var ls []Local
			for _, g := range []*guest{v, w, r} {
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
	// Another bridge of host A, not the agent's: br_netfilter's iptables
	// calls and the masquerade apply to it.
	in(t, a, func() {
		must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-host"}}))
		br, _ := netlink.LinkByName("br-host")
		must(t, netlink.LinkSetUp(br))
	})
	p := addGuestOn(t, a, "br-host", "hp", "02:00:00:00:00:08", "10.2.0.8", false)
	q := addGuestOn(t, a, "br-host", "hq", "02:00:00:00:00:09", "10.2.0.9", false)

	for _, c := range []struct {
		name     string
		from, to *guest
	}{{"on one bridge", v, w}, {"across the VXLAN devices", v, r}, {"back across the VXLAN devices", r, v}} {
		if got := sourceAt(t, c.from, c.to); got != c.from.ip {
			t.Errorf("%s: a datagram from %s arrived from %q, want %s", c.name, c.from.ip, got, c.from.ip)
		}
	}
	// The underlay is the hosts' own traffic: their VXLAN datagrams are
	// still tracked.
	vxlan := func(f *netlink.ConntrackFlow) bool {
		return f.Forward.Protocol == unix.IPPROTO_UDP && f.Forward.DstPort == VXLANPort
	}
	for i, h := range []int{a, b} {
		if fs := tracked(t, h, v.ip, w.ip, r.ip); len(fs) > 0 {
			t.Errorf("host %d tracks tenant flows: %v", i, fs)
		}
		if fs := flows(t, h, vxlan); len(fs) == 0 {
			t.Errorf("host %d does not track the underlay's VXLAN datagrams", i)
		}
	}
	if got := sourceAt(t, p, q); got != vteps[0].String() {
		t.Errorf("on the host's own bridge a datagram from %s arrived from %q, want it masqueraded to %s", p.ip, got, vteps[0])
	}
	if fs := tracked(t, a, p.ip); len(fs) == 0 {
		t.Error("the host does not track the flows of its own bridge")
	}
}

// TestHostNetfilterLeavesTenantIPv6Alone is TestHostNetfilterLeavesTenantsAlone
// for IPv6 (bridge-nf-call-ip6tables 1), on one bridge. The guards drop a
// guest's IPv6, so these guests sit on unguarded ports of the VNI's bridge.
func TestHostNetfilterLeavesTenantIPv6Alone(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		err := sysctl(DefaultSysctlDir, "bridge/bridge-nf-call-ip6tables", "1")
		if errors.Is(err, fs.ErrNotExist) {
			t.Skip("br_netfilter is not loaded: modprobe br_netfilter")
		}
		must(t, err)
		must(t, netlink.LinkAdd(&netlink.Dummy{LinkAttrs: netlink.LinkAttrs{Name: "uplink"}}))
		u, _ := netlink.LinkByName("uplink")
		must(t, netlink.AddrAdd(u, &netlink.Addr{IPNet: &net.IPNet{IP: net.ParseIP("2001:db8::1"), Mask: net.CIDRMask(64, 128)}, Flags: unix.IFA_F_NODAD}))
		must(t, netlink.LinkSetUp(u))
		must(t, Netlink{}.EnsureVNI(100, "", netip.MustParseAddr("192.0.2.1"), 1450))
		must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-host"}}))
		br, _ := netlink.LinkByName("br-host")
		must(t, netlink.LinkSetUp(br))
	})
	masquerade(t, h, nftables.TableFamilyIPv6)
	v := addGuest(t, h, 100, "gv", "02:ec:00:00:00:05", "10.1.0.5", false)
	w := addGuest(t, h, 100, "gw", "02:ec:00:00:00:06", "10.1.0.6", false)
	p := addGuestOn(t, h, "br-host", "hp", "02:00:00:00:00:08", "10.2.0.8", false)
	q := addGuestOn(t, h, "br-host", "hq", "02:00:00:00:00:09", "10.2.0.9", false)
	for g, a := range map[*guest]string{v: "fd00::5", w: "fd00::6", p: "fd01::8", q: "fd01::9"} {
		if out, err := run(t, g.pid, "ip", "-6", "addr", "add", a+"/64", "dev", "eth0", "nodad"); err != nil {
			t.Fatal(out)
		}
	}
	if got := sourceOf(t, v.pid, w.pid, netip.MustParseAddr("fd00::6")); got != "fd00::5" {
		t.Errorf("a datagram from fd00::5 arrived from %q", got)
	}
	if fs := tracked(t, h, "fd00::5", "fd00::6"); len(fs) > 0 {
		t.Errorf("the host tracks tenant flows: %v", fs)
	}
	if got := sourceOf(t, p.pid, q.pid, netip.MustParseAddr("fd01::9")); got != "2001:db8::1" {
		t.Errorf("on the host's own bridge a datagram from fd01::8 arrived from %q, want it masqueraded to 2001:db8::1", got)
	}
	if fs := tracked(t, h, "fd01::8"); len(fs) == 0 {
		t.Error("the host does not track the flows of its own bridge")
	}
}

// exempted returns the bridges in the agent's nftables table, or nil
// without the table.
func exempted(t *testing.T) []string {
	t.Helper()
	out, err := Exempted()
	must(t, err)
	return out
}

// TestNetfilterTable: the agent's nftables table holds its bridges, and
// only its own; EnsureVNI puts it back when it went, and it goes with the
// last VNI.
func TestNetfilterTable(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	local := netip.MustParseAddr("192.0.2.1")
	in(t, h, func() {
		must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-9"}}))
		must(t, Netlink{}.EnsureVNI(7, "", local, 1450))
		must(t, Netlink{}.EnsureVNI(8, "", local, 1450))
		if got := exempted(t); !slices.Equal(got, []string{"br-7", "br-8"}) {
			t.Errorf("exempted %v, want br-7 and br-8 (not the host's br-9)", got)
		}
		c, err := nftables.New()
		must(t, err)
		c.DelTable(&nftables.Table{Family: nftables.TableFamilyBridge, Name: Mark})
		must(t, c.Flush())
		must(t, Netlink{}.EnsureVNI(7, "", local, 1450))
		if got := exempted(t); !slices.Equal(got, []string{"br-7", "br-8"}) {
			t.Errorf("after the table was deleted and br-7 ensured: exempted %v, want br-7 and br-8", got)
		}
		must(t, Netlink{}.DeleteVNI(7))
		if got := exempted(t); !slices.Equal(got, []string{"br-8"}) {
			t.Errorf("after DeleteVNI(7): exempted %v, want br-8", got)
		}
		must(t, Netlink{}.DeleteVNI(8))
		if got := exempted(t); got != nil {
			t.Errorf("after the last VNI went the table holds %v, want no table", got)
		}
		must(t, Netlink{}.DeleteVNI(8))
	})
}

// shape describes the agent's nftables table: each chain (hook, priority,
// rules) and set (key type, elements); "" without the table.
func shape(t *testing.T) string {
	t.Helper()
	c, err := nftables.New()
	must(t, err)
	tbl, err := c.ListTableOfFamily(Mark, nftables.TableFamilyBridge)
	if errors.Is(err, unix.ENOENT) {
		return ""
	}
	must(t, err)
	var parts []string
	chains, err := c.ListChainsOfTableFamily(nftables.TableFamilyBridge)
	must(t, err)
	for _, ch := range chains {
		if ch.Table.Name != Mark {
			continue
		}
		rules, err := c.GetRules(tbl, ch)
		must(t, err)
		hook, prio := "-", "-"
		if ch.Hooknum != nil && ch.Priority != nil {
			hook, prio = strconv.Itoa(int(*ch.Hooknum)), strconv.Itoa(int(*ch.Priority))
		}
		parts = append(parts, fmt.Sprintf("chain %s hook %s priority %s rules %d", ch.Name, hook, prio, len(rules)))
	}
	sets, err := c.GetSets(tbl)
	must(t, err)
	for _, s := range sets {
		elems, err := c.GetSetElements(s)
		must(t, err)
		var names []string
		for _, e := range elems {
			names = append(names, strings.TrimRight(string(e.Key), "\x00"))
		}
		slices.Sort(names)
		parts = append(parts, fmt.Sprintf("set %s %s %v", s.Name, s.KeyType.Name, names))
	}
	slices.Sort(parts)
	return strings.Join(parts, "; ")
}

const wantShape = "chain prerouting hook 0 priority -300 rules 1; set bridges ifname [br-7]"

// TestNetfilterTableReplacesAForeignOne: a table of the agent's name that
// is not as the agent makes it (another priority, another set type, a
// chain more that drops) is replaced whole by the next EnsureVNI.
func TestNetfilterTableReplacesAForeignOne(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		c, err := nftables.New()
		must(t, err)
		tbl := c.AddTable(&nftables.Table{Family: nftables.TableFamilyBridge, Name: Mark})
		must(t, c.AddSet(&nftables.Set{Table: tbl, Name: exemptSet, KeyType: nftables.TypeIPAddr}, nil))
		c.AddChain(&nftables.Chain{Name: "prerouting", Table: tbl, Type: nftables.ChainTypeFilter,
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityRef(-200)})
		drop := nftables.ChainPolicyDrop
		c.AddChain(&nftables.Chain{Name: "forward", Table: tbl, Type: nftables.ChainTypeFilter,
			Hooknum: nftables.ChainHookForward, Priority: nftables.ChainPriorityFilter, Policy: &drop})
		must(t, c.Flush())
		must(t, Netlink{}.EnsureVNI(7, "", netip.MustParseAddr("192.0.2.1"), 1450))
		if got := shape(t); got != wantShape {
			t.Errorf("the table is %q, want %q", got, wantShape)
		}
	})
}

// TestNetfilterTableRewrittenOnlyWhenChanged: a table as the agent makes it
// is current, and EnsureVNI leaves it be; one changed (an element more, a
// rule more) is not, and EnsureVNI makes it so again.
func TestNetfilterTableRewrittenOnlyWhenChanged(t *testing.T) {
	userns.Require(t)
	h := netnsProc(t)
	in(t, h, func() {
		must(t, Netlink{}.EnsureVNI(7, "", netip.MustParseAddr("192.0.2.1"), 1450))
		current := func() bool {
			bridges, err := agentBridges()
			must(t, err)
			c, err := nftables.New()
			must(t, err)
			return exemptionCurrent(c, bridges)
		}
		if !current() {
			t.Fatalf("the table EnsureVNI made is not current: %s", shape(t))
		}
		tbl := &nftables.Table{Family: nftables.TableFamilyBridge, Name: Mark}
		for name, change := range map[string]func(c *nftables.Conn){
			"an element more": func(c *nftables.Conn) {
				must(t, c.SetAddElements(&nftables.Set{Table: tbl, Name: exemptSet, KeyType: nftables.TypeIFName},
					[]nftables.SetElement{{Key: ifname("br-x")}}))
			},
			"a rule more": func(c *nftables.Conn) {
				c.AddRule(&nftables.Rule{Table: tbl, Chain: &nftables.Chain{Name: "prerouting", Table: tbl}, Exprs: []expr.Any{&expr.Counter{}}})
			},
		} {
			c, err := nftables.New()
			must(t, err)
			change(c)
			must(t, c.Flush())
			if current() {
				t.Errorf("with %s the table is current: %s", name, shape(t))
			}
			must(t, Netlink{}.EnsureVNI(7, "", netip.MustParseAddr("192.0.2.1"), 1450))
			if got := shape(t); got != wantShape || !current() {
				t.Errorf("after %s and EnsureVNI the table is %q, want %q", name, got, wantShape)
			}
		}
	})
}
