// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package evpncontext

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/netip"
)

// Binding is where a host plumbed an attachment: what the agent's Attach
// answers and the backend's Commit takes, opaque to core
// (AttachResponse.binding). The route the backend originates is of it.
type Binding struct {
	// VTEP is the host's VXLAN source address, its identity in the fabric.
	VTEP netip.Addr `json:"vtep"`
	// MAC is the interface's: its context's.
	MAC string `json:"mac"`
}

// Encode returns b as JSON. One binding has one encoding: core compares the
// bytes, and recovers the Machine when an attachment's change. So the
// encoding must stay what it is, across versions too.
func (b Binding) Encode() []byte {
	out, err := json.Marshal(b)
	if err != nil {
		panic(err) // a struct of an address and a string always marshals
	}
	return out
}

// DecodeBinding parses and validates a binding. It takes the bytes Encode
// returns and no others.
func DecodeBinding(data []byte) (Binding, error) {
	var b Binding
	if err := json.Unmarshal(data, &b); err != nil {
		return Binding{}, fmt.Errorf("evpn binding: %w", err)
	}
	if !b.VTEP.Is4() {
		return Binding{}, fmt.Errorf("evpn binding: vtep %q is not an IPv4 address", b.VTEP)
	}
	mac, err := ParseMAC(b.MAC)
	if err != nil {
		return Binding{}, fmt.Errorf("evpn binding: %w", err)
	}
	if b.MAC = mac; !bytes.Equal(b.Encode(), data) {
		return Binding{}, fmt.Errorf("evpn binding: %q is not in its one form, %q", data, b.Encode())
	}
	return b, nil
}
