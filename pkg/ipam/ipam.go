// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ipam allocates a machine interface's MAC and IPv4 address on a
// Network: pure functions over the Network's existing leases.
package ipam

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/netip"
)

// MACPrefix is the first two bytes of every MAC: locally administered (bit
// 1 of the first byte), unicast (bit 0 clear).
var MACPrefix = [2]byte{0x02, 0xec}

// MaxMACAttempts is how many hashes of a subject are tried before giving
// up on a MAC that collides with every one.
const MaxMACAttempts = 16

// ErrExhausted: the CIDR has no free address, or no MAC could be found.
var ErrExhausted = errors.New("exhausted")

// Lease is an allocated MAC and address.
type Lease struct {
	MAC string
	IP  netip.Addr
}

// MAC returns the attempt-th candidate MAC of subject: MACPrefix, then the
// first four bytes of SHA-256(subject "/" attempt).
func MAC(subject string, attempt int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s/%d", subject, attempt))
	return net.HardwareAddr{MACPrefix[0], MACPrefix[1], sum[0], sum[1], sum[2], sum[3]}.String()
}

// Reserved reports whether addr is no interface's in cidr: the network
// address, the first address (kept for a gateway) and the broadcast address.
func Reserved(cidr netip.Prefix, addr netip.Addr) bool {
	network := cidr.Masked().Addr()
	return addr == network || addr == network.Next() || addr == broadcast(cidr)
}

func broadcast(cidr netip.Prefix) netip.Addr {
	a := cidr.Masked().Addr().As4()
	host := uint32(1)<<(32-cidr.Bits()) - 1
	v := uint32(a[0])<<24 | uint32(a[1])<<16 | uint32(a[2])<<8 | uint32(a[3]) | host
	return netip.AddrFrom4([4]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)})
}

// Allocate returns a lease for subject on a Network with cidr and the
// existing leases: the first candidate MAC (MAC) no lease has, and the
// lowest address of cidr that is neither reserved nor leased.
func Allocate(cidr netip.Prefix, subject string, leases []Lease) (Lease, error) {
	if !cidr.Addr().Is4() || cidr.Bits() > 30 {
		return Lease{}, fmt.Errorf("cidr %s: not an IPv4 prefix of /30 or shorter", cidr)
	}
	macs := map[string]bool{}
	ips := map[netip.Addr]bool{}
	for _, l := range leases {
		macs[l.MAC] = true
		ips[l.IP] = true
	}
	var out Lease
	for attempt := range MaxMACAttempts {
		if m := MAC(subject, attempt); !macs[m] {
			out.MAC = m
			break
		}
	}
	if out.MAC == "" {
		return Lease{}, fmt.Errorf("%w: no free MAC for %s after %d attempts", ErrExhausted, subject, MaxMACAttempts)
	}
	for a := cidr.Masked().Addr(); cidr.Contains(a); a = a.Next() {
		if !Reserved(cidr, a) && !ips[a] {
			out.IP = a
			return out, nil
		}
	}
	return Lease{}, fmt.Errorf("%w: %s has no free address", ErrExhausted, cidr)
}
