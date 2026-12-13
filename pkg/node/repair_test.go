// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/vishvananda/netlink"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
)

func readSysctl(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("/proc/sys/net/" + name)
	must(t, err)
	return strings.TrimSpace(string(b))
}

func writeSysctl(t *testing.T, name, value string) {
	t.Helper()
	must(t, os.WriteFile("/proc/sys/net/"+name, []byte(value), 0))
}

// ingressFilters is the number of filters on the link's tc ingress (0
// without a clsact qdisc).
func ingressFilters(t *testing.T, name string) int {
	t.Helper()
	l, err := netlink.LinkByName(name)
	must(t, err)
	fs, err := netlink.FilterList(l, netlink.HANDLE_MIN_INGRESS)
	if err != nil {
		return 0
	}
	return len(fs)
}

// TestRepairRestoresTheGuards: a tap's guard and a bridge's isolation that
// were removed while the agent runs (someone ran tc or sysctl) are back
// after the next Repair.
func TestRepairRestoresTheGuards(t *testing.T) {
	userns.Require(t)
	n, _ := newNode(t, t.TempDir(), dataplane.Netlink{})
	_, err := n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	t.Cleanup(func() {
		_ = dataplane.Netlink{}.DeleteTap(TapName("a7"))
		_ = dataplane.Netlink{}.DeleteVNI(7)
	})
	tap, br := TapName("a7"), dataplane.BridgeName(7)
	for _, dev := range []string{tap, br} {
		l, err := netlink.LinkByName(dev)
		must(t, err)
		must(t, netlink.QdiscDel(&netlink.GenericQdisc{
			QdiscAttrs: netlink.QdiscAttrs{LinkIndex: l.Attrs().Index, Handle: netlink.MakeHandle(0xffff, 0), Parent: netlink.HANDLE_CLSACT},
			QdiscType:  "clsact",
		}))
		if ingressFilters(t, dev) != 0 {
			t.Fatalf("%s still has its ingress filter", dev)
		}
	}
	writeSysctl(t, "ipv4/conf/"+br+"/rp_filter", "0")
	writeSysctl(t, "ipv4/conf/"+br+"/arp_ignore", "0")
	writeSysctl(t, "ipv6/conf/"+tap+"/disable_ipv6", "0")

	must(t, n.Repair())
	for _, dev := range []string{tap, br} {
		if ingressFilters(t, dev) == 0 {
			t.Errorf("Repair did not restore %s's ingress filter", dev)
		}
	}
	for name, want := range map[string]string{
		"ipv4/conf/" + br + "/rp_filter":     "1",
		"ipv4/conf/" + br + "/arp_ignore":    "8",
		"ipv6/conf/" + tap + "/disable_ipv6": "1",
	} {
		if got := readSysctl(t, name); got != want {
			t.Errorf("after Repair %s is %s, want %s", name, got, want)
		}
	}
}
