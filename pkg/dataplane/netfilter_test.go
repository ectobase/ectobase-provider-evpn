// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"errors"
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

// masquerade gives host a NAT rule that masquerades whatever leaves it,
// as kindnet's masquerade agent does for every destination outside the
// cluster's networks.
func masquerade(t *testing.T, host int) {
	t.Helper()
	in(t, host, func() {
		c, err := nftables.New()
		must(t, err)
		tbl := c.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "host-nat"})
		ch := c.AddChain(&nftables.Chain{Name: "postrouting", Table: tbl, Type: nftables.ChainTypeNAT,
			Hooknum: nftables.ChainHookPostrouting, Priority: nftables.ChainPriorityNATSource})
		c.AddRule(&nftables.Rule{Table: tbl, Chain: ch, Exprs: []expr.Any{&expr.Masq{}}})
		must(t, c.Flush())
	})
}

// sourceAt sends UDP datagrams from one guest to another and returns the
// IPv4 source address they arrive with; "" when none arrives.
func sourceAt(t *testing.T, from, to *guest) string {
	t.Helper()
	marker := "ectobase-netfilter-test"
	fd := capture(t, to.pid, "eth0")
	in(t, from.pid, func() {
		s, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
		must(t, err)
		defer func() { _ = unix.Close(s) }()
		dst := &unix.SockaddrInet4{Port: 9999, Addr: [4]byte(net.ParseIP(to.ip).To4())}
		for range 3 {
			_ = unix.Sendto(s, []byte(marker), 0, dst)
			time.Sleep(100 * time.Millisecond)
		}
	})
	for _, f := range frames(fd, 300*time.Millisecond) {
		if len(f) >= 34 && f[12] == 0x08 && f[13] == 0x00 && strings.Contains(string(f), marker) {
			return net.IP(f[26:30]).String()
		}
	}
	return ""
}

// tracked returns the flows of host's conntrack table from or to any of
// the addresses.
func tracked(t *testing.T, host int, ips ...string) []string {
	t.Helper()
	var out []string
	in(t, host, func() {
		flows, err := netlink.ConntrackTableList(netlink.ConntrackTable, netlink.FAMILY_V4)
		must(t, err)
		for _, f := range flows {
			if slices.Contains(ips, f.Forward.SrcIP.String()) || slices.Contains(ips, f.Forward.DstIP.String()) {
				out = append(out, f.String())
			}
		}
	})
	return out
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
			must(t, Netlink{}.EnsureVNI(100, vteps[i], 1450))
		})
		masquerade(t, h)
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
	for i, h := range []int{a, b} {
		if flows := tracked(t, h, v.ip, w.ip, r.ip); len(flows) > 0 {
			t.Errorf("host %d tracks tenant flows: %v", i, flows)
		}
	}
	if got := sourceAt(t, p, q); got != vteps[0].String() {
		t.Errorf("on the host's own bridge a datagram from %s arrived from %q, want it masqueraded to %s", p.ip, got, vteps[0])
	}
	if flows := tracked(t, a, p.ip); len(flows) == 0 {
		t.Error("the host does not track the flows of its own bridge")
	}
}

// exempted returns the bridges in the agent's nftables set, or nil without
// its table.
func exempted(t *testing.T) []string {
	t.Helper()
	c, err := nftables.New()
	must(t, err)
	tbl, err := c.ListTableOfFamily(Mark, nftables.TableFamilyBridge)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	must(t, err)
	set, err := c.GetSetByName(tbl, exemptSet)
	must(t, err)
	elems, err := c.GetSetElements(set)
	must(t, err)
	out := []string{}
	for _, e := range elems {
		out = append(out, strings.TrimRight(string(e.Key), "\x00"))
	}
	slices.Sort(out)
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
		must(t, Netlink{}.EnsureVNI(7, local, 1450))
		must(t, Netlink{}.EnsureVNI(8, local, 1450))
		if got := exempted(t); !slices.Equal(got, []string{"br-7", "br-8"}) {
			t.Errorf("exempted %v, want br-7 and br-8 (not the host's br-9)", got)
		}
		c, err := nftables.New()
		must(t, err)
		c.DelTable(&nftables.Table{Family: nftables.TableFamilyBridge, Name: Mark})
		must(t, c.Flush())
		must(t, Netlink{}.EnsureVNI(7, local, 1450))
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
