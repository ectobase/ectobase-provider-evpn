// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package evpncontext holds what an evpn network attachment carries through
// core, opaque to it: its grant's context (NetworkAttachment
// status.context), which the controller's Prepare returns, the agent's
// Attach plumbs and the backend's Commit originates, and its binding
// (Binding), which Attach answers and Commit takes.
package evpncontext

import (
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
)

// MaxVNI is the highest VNI the fabric uses: a route distinguisher of type
// 1 (<VTEP IPv4>:<number>) has a 16-bit number, and the VNI is that number.
const MaxVNI = 65535

// Context is an attachment's network: the UID of its Network, the VNI, and the
// interface's MAC, IPv4 address, prefix length and MTU.
type Context struct {
	// Network tells apart two Networks that had the same VNI one after the other.
	// Empty in a context made before it was recorded.
	Network   string `json:"network,omitempty"`
	VNI       uint32 `json:"vni"`
	MAC       string `json:"mac"`
	IP        string `json:"ip"`
	PrefixLen int    `json:"prefixLen"`
	MTU       uint32 `json:"mtu"`
}

// Encode returns c as JSON.
func (c Context) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // a struct of strings and numbers always marshals
	}
	return b
}

// Decode parses and validates a context. Its MAC is in the canonical form.
func Decode(b []byte) (Context, error) {
	var c Context
	if err := json.Unmarshal(b, &c); err != nil {
		return Context{}, fmt.Errorf("evpn context: %w", err)
	}
	if err := c.Validate(); err != nil {
		return Context{}, err
	}
	c.MAC, _ = ParseMAC(c.MAC)
	return c, nil
}

// Validate checks c.
func (c Context) Validate() error {
	if c.VNI < 1 || c.VNI > MaxVNI {
		return fmt.Errorf("evpn context: vni %d is not in 1..%d", c.VNI, MaxVNI)
	}
	if _, err := ParseMAC(c.MAC); err != nil {
		return fmt.Errorf("evpn context: %w", err)
	}
	ip, err := netip.ParseAddr(c.IP)
	if err != nil || !ip.Is4() {
		return fmt.Errorf("evpn context: ip %q is not an IPv4 address", c.IP)
	}
	if c.PrefixLen < 1 || c.PrefixLen > 30 {
		return fmt.Errorf("evpn context: prefixLen %d is not in 1..30", c.PrefixLen)
	}
	if c.MTU < 576 || c.MTU > 9000 {
		return fmt.Errorf("evpn context: mtu %d is not in 576..9000", c.MTU)
	}
	return nil
}

// Prefix is the interface's address with its prefix length; an error for
// a context whose IP is not IPv4 or whose prefix length is out of range.
func (c Context) Prefix() (netip.Prefix, error) {
	ip, err := netip.ParseAddr(c.IP)
	if err != nil || !ip.Is4() {
		return netip.Prefix{}, fmt.Errorf("evpn context: ip %q is not an IPv4 address", c.IP)
	}
	p := netip.PrefixFrom(ip, c.PrefixLen)
	if !p.IsValid() {
		return netip.Prefix{}, fmt.Errorf("evpn context: prefixLen %d is not in 0..32", c.PrefixLen)
	}
	return p, nil
}

// ParseMAC parses a unicast Ethernet MAC address and returns it in its
// canonical lower-case form.
func ParseMAC(s string) (string, error) {
	hw, err := net.ParseMAC(s)
	if err != nil || len(hw) != 6 {
		return "", fmt.Errorf("mac %q is not an Ethernet address", s)
	}
	if hw[0]&1 != 0 {
		return "", fmt.Errorf("mac %q is a multicast address", s)
	}
	return hw.String(), nil
}
