// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"fmt"
	"net/netip"
	"strconv"
	"strings"
)

// Dataplane plumbs the kernel. Every method is idempotent.
type Dataplane interface {
	// EnsureVNI creates, or adopts, br-<vni> and vx-<vni> for network, with local
	// as the VXLAN source and mtu, enslaved and up, out of the host's IP stack,
	// with the bridge's frames untracked by the host's netfilter (the
	// agent's nftables table: no conntrack, no NAT).
	// The bridge carries the name of its network, and is refused to any other.
	// An adopted vx-<vni> of another VXLAN id, source or port is made again.
	// A new one checks its senders (FDB.Checked) from the start; an adopted
	// one stays as it is until WriteFDB.
	EnsureVNI(vni uint32, network string, local netip.Addr, mtu uint32) error
	// NetworkOf returns the network that br-<vni> was made for, "" if it was not
	// recorded, and whether the agent has that bridge.
	NetworkOf(vni uint32) (network string, exists bool, err error)
	// DeleteVNI deletes both, and the bridge from the nftables table (the
	// table with the last); gone (or not the agent's) is done.
	DeleteVNI(vni uint32) error
	// EnsureTap creates, or adopts, the persistent tap, enslaved to
	// br-<vni>, guarded (Guard) and up.
	EnsureTap(t Tap) error
	// DeleteTap deletes it; gone (or not the agent's) is done.
	DeleteTap(name string) error
	// VNIs lists the VNIs of which the agent made a device, also if only
	// one of the two is left; Taps the agent's taps.
	VNIs() ([]uint32, error)
	Taps() ([]string, error)
	// TapInUse reports whether a VM has queues of the agent's tap open, and
	// the VNI of the bridge it is a port of (0: none).
	TapInUse(name string) (vni uint32, inUse bool, err error)
	// ReadFDB returns a VNI's forwarding state; WriteFDB makes have want.
	ReadFDB(vni uint32) (FDB, error)
	WriteFDB(vni uint32, have, want FDB) error
}

// Tap is an attachment's tap.
type Tap struct {
	Name string
	VNI  uint32
	MTU  uint32
	// Queues is its queue pairs: multi-queue with more than one. A tap in
	// use (a VM has its queues open) keeps the queues it has.
	Queues int
	// Guard is what its guest may send; its MAC gets a static entry on
	// the tap unless the bridge has one for it already (FDB.Ports).
	Guard Guard
}

// TapPrefix starts every tap the agent makes.
const TapPrefix = "ecto"

// BridgeName and VXLANName are a VNI's devices.
func BridgeName(vni uint32) string { return fmt.Sprintf("br-%d", vni) }
func VXLANName(vni uint32) string  { return fmt.Sprintf("vx-%d", vni) }

// vniOf returns the VNI of a device named by VXLANName: canonical names
// only (no sign, no leading zeros), VNIs 1 to 2^24-1.
func vniOf(name string) (uint32, bool) {
	s, ok := strings.CutPrefix(name, "vx-")
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 24)
	if err != nil || v == 0 || strconv.FormatUint(v, 10) != s {
		return 0, false
	}
	return uint32(v), true
}
