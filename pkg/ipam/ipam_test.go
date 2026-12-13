// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ipam

import (
	"errors"
	"net"
	"net/netip"
	"testing"
)

func TestMAC(t *testing.T) {
	a, b := MAC("uid-1/eth0", 0), MAC("uid-1/eth0", 1)
	if a == b || a != MAC("uid-1/eth0", 0) {
		t.Fatalf("MAC is not a stable function of subject and attempt: %s %s", a, b)
	}
	hw, err := net.ParseMAC(a)
	if err != nil || hw[0] != 0x02 || hw[1] != 0xec {
		t.Fatalf("MAC %s: want the prefix 02:ec", a)
	}
}

func TestAllocateFirstFreeAddress(t *testing.T) {
	cidr := netip.MustParsePrefix("10.10.0.0/24")
	l, err := Allocate(cidr, "s1", nil)
	if err != nil || l.IP != netip.MustParseAddr("10.10.0.2") || l.MAC != MAC("s1", 0) {
		t.Fatalf("first lease = %+v, %v; want 10.10.0.2 (.0 and .1 reserved) and the first MAC", l, err)
	}
	l2, err := Allocate(cidr, "s2", []Lease{l, {MAC: "02:ec:00:00:00:09", IP: netip.MustParseAddr("10.10.0.3")}})
	if err != nil || l2.IP != netip.MustParseAddr("10.10.0.4") {
		t.Fatalf("third lease = %+v, %v; want 10.10.0.4", l2, err)
	}
}

func TestAllocateRetriesACollidingMAC(t *testing.T) {
	cidr := netip.MustParsePrefix("10.10.0.0/24")
	taken := []Lease{{MAC: MAC("s1", 0), IP: netip.MustParseAddr("10.10.0.2")}, {MAC: MAC("s1", 1), IP: netip.MustParseAddr("10.10.0.3")}}
	l, err := Allocate(cidr, "s1", taken)
	if err != nil || l.MAC != MAC("s1", 2) {
		t.Fatalf("lease = %+v, %v; want the third candidate MAC", l, err)
	}
	var all []Lease
	for i := range MaxMACAttempts {
		all = append(all, Lease{MAC: MAC("s9", i)})
	}
	if _, err := Allocate(cidr, "s9", all); !errors.Is(err, ErrExhausted) {
		t.Fatalf("every MAC taken: %v, want ErrExhausted", err)
	}
}

func TestAllocateExhaustsASmallCIDR(t *testing.T) {
	cidr := netip.MustParsePrefix("10.10.0.0/29") // .2 to .6
	var leases []Lease
	for i := range 5 {
		l, err := Allocate(cidr, string(rune('a'+i)), leases)
		if err != nil {
			t.Fatalf("lease %d: %v", i, err)
		}
		leases = append(leases, l)
	}
	if got := leases[4].IP; got != netip.MustParseAddr("10.10.0.6") {
		t.Fatalf("last lease %s, want 10.10.0.6 (.7 is the broadcast)", got)
	}
	if _, err := Allocate(cidr, "f", leases); !errors.Is(err, ErrExhausted) {
		t.Fatalf("a full /29: %v, want ErrExhausted", err)
	}
}

func TestReserved(t *testing.T) {
	cidr := netip.MustParsePrefix("192.168.4.0/22")
	for a, want := range map[string]bool{"192.168.4.0": true, "192.168.4.1": true, "192.168.7.255": true, "192.168.4.2": false, "192.168.5.0": false} {
		if got := Reserved(cidr, netip.MustParseAddr(a)); got != want {
			t.Errorf("Reserved(%s) = %v, want %v", a, got, want)
		}
	}
}

func TestAllocateRejectsIPv6AndTinyPrefixes(t *testing.T) {
	for _, c := range []string{"fd00::/64", "10.0.0.0/31"} {
		if _, err := Allocate(netip.MustParsePrefix(c), "s", nil); err == nil {
			t.Errorf("Allocate(%s) succeeded", c)
		}
	}
}
