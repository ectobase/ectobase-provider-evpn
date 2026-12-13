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
	// EnsureVNI creates, or adopts, br-<vni> and vx-<vni> with local as the
	// VXLAN source and mtu, enslaved and up.
	EnsureVNI(vni uint32, local netip.Addr, mtu uint32) error
	// DeleteVNI deletes both; gone is done.
	DeleteVNI(vni uint32) error
	// EnsureTap creates, or adopts, the persistent tap name with queues
	// queue pairs (multi-queue when more than one) and mtu, enslaved to
	// br-<vni> and up.
	EnsureTap(name string, vni uint32, mtu uint32, queues int) error
	// DeleteTap deletes it; gone is done.
	DeleteTap(name string) error
	// VNIs lists the VNIs whose devices exist; Taps the agent's taps.
	VNIs() ([]uint32, error)
	Taps() ([]string, error)
	// ReadFDB returns a VNI's forwarding state; WriteFDB makes have want.
	ReadFDB(vni uint32) (FDB, error)
	WriteFDB(vni uint32, have, want FDB) error
}

// TapPrefix starts every tap the agent makes.
const TapPrefix = "ecto"

// BridgeName and VXLANName are a VNI's devices.
func BridgeName(vni uint32) string { return fmt.Sprintf("br-%d", vni) }
func VXLANName(vni uint32) string  { return fmt.Sprintf("vx-%d", vni) }

// vniOf returns the VNI of a device named by VXLANName.
func vniOf(name string) (uint32, bool) {
	s, ok := strings.CutPrefix(name, "vx-")
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 32)
	return uint32(v), err == nil
}
