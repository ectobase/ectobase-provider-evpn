// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vishvananda/netlink"
)

// TestIsolateWithoutIPv6: on a host booted without IPv6 (ipv6.disable=1:
// no net/ipv6 sysctls at all) a device is already out of the host's IPv6
// stack, so the missing ipv6/conf sysctls are done; a missing IPv4 sysctl
// is still an error.
func TestIsolateWithoutIPv6(t *testing.T) {
	root := t.TempDir()
	old := sysctlRoot
	sysctlRoot = root
	t.Cleanup(func() { sysctlRoot = old })

	vx := &netlink.Vxlan{LinkAttrs: netlink.LinkAttrs{Name: "vx-7"}}
	if err := isolate(vx, false); err != nil {
		t.Errorf("isolating a VXLAN device without IPv6: %v", err)
	}

	off := false
	br := &netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: "br-7"}, MulticastSnooping: &off}
	must(t, os.MkdirAll(filepath.Join(root, "ipv4/conf/br-7"), 0o755))
	if err := isolate(br, true); err != nil {
		t.Errorf("isolating a bridge without IPv6: %v", err)
	}
	for _, s := range []string{"arp_ignore", "rp_filter", "drop_unicast_in_l2_multicast"} {
		if _, err := os.Stat(filepath.Join(root, "ipv4/conf/br-7", s)); err != nil {
			t.Errorf("%s was not written: %v", s, err)
		}
	}

	must(t, os.RemoveAll(filepath.Join(root, "ipv4")))
	if err := isolate(br, true); err == nil || !strings.Contains(err.Error(), "ipv4/conf/br-7/rp_filter") || strings.Contains(err.Error(), "ipv6") {
		t.Errorf("isolating a bridge without its IPv4 sysctls: %v, want only the IPv4 sysctls' errors", err)
	}
}
