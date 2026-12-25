// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package evpncontext

import (
	"strings"
	"testing"
)

func valid() Context {
	return Context{Network: "0b1c2d3e-0000-4000-8000-000000000001", VNI: 10001, MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", PrefixLen: 24, MTU: 1450}
}

func TestRoundTrip(t *testing.T) {
	c := valid()
	got, err := Decode(c.Encode())
	if err != nil || got != c {
		t.Fatalf("Decode(Encode(%+v)) = %+v, %v", c, got, err)
	}
	if want := `{"network":"0b1c2d3e-0000-4000-8000-000000000001","vni":10001,"mac":"02:ec:00:00:00:01","ip":"10.10.0.2","prefixLen":24,"mtu":1450}`; string(c.Encode()) != want {
		t.Fatalf("Encode = %s, want %s", c.Encode(), want)
	}
	if p, err := c.Prefix(); err != nil || p.String() != "10.10.0.2/24" {
		t.Fatalf("Prefix = %s, %v", p, err)
	}
	for _, bad := range []Context{{IP: "x", PrefixLen: 24}, {IP: "fd00::1", PrefixLen: 24}, {IP: "10.10.0.2", PrefixLen: 33}, {IP: "10.10.0.2", PrefixLen: -1}} {
		if p, err := bad.Prefix(); err == nil {
			t.Errorf("Prefix of %+v = %s, want an error", bad, p)
		}
	}
}

func TestValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*Context)
		want   string
	}{
		"vni 0":         {func(c *Context) { c.VNI = 0 }, "vni 0"},
		"vni too high":  {func(c *Context) { c.VNI = MaxVNI + 1 }, "vni 65536"},
		"bad mac":       {func(c *Context) { c.MAC = "nope" }, "not an Ethernet address"},
		"multicast mac": {func(c *Context) { c.MAC = "01:00:5e:00:00:01" }, "multicast"},
		"ipv6":          {func(c *Context) { c.IP = "fd00::1" }, "not an IPv4"},
		"prefix 0":      {func(c *Context) { c.PrefixLen = 0 }, "prefixLen 0"},
		"prefix 31":     {func(c *Context) { c.PrefixLen = 31 }, "prefixLen 31"},
		"mtu too small": {func(c *Context) { c.MTU = 100 }, "mtu 100"},
		"mtu too large": {func(c *Context) { c.MTU = 9001 }, "mtu 9001"},
	} {
		t.Run(name, func(t *testing.T) {
			c := valid()
			tc.mutate(&c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate = %v, want an error with %q", err, tc.want)
			}
			if _, err := Decode(c.Encode()); err == nil {
				t.Fatal("Decode accepted it")
			}
		})
	}
	if _, err := Decode([]byte("{")); err == nil {
		t.Fatal("Decode accepted broken JSON")
	}
}

func TestParseMAC(t *testing.T) {
	got, err := ParseMAC("02:EC:00:00:00:0A")
	if err != nil || got != "02:ec:00:00:00:0a" {
		t.Fatalf("ParseMAC = %q, %v", got, err)
	}
	if _, err := ParseMAC("02:ec:00:00:00:00:00:01"); err == nil {
		t.Fatal("ParseMAC accepted an EUI-64")
	}
}
