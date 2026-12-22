// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package evpncontext

import (
	"net/netip"
	"testing"
)

// The bytes are part of the contract: another encoding, from a later version
// too, would change the binding of every running attachment.
func TestBindingRoundTrip(t *testing.T) {
	b := Binding{VTEP: netip.MustParseAddr("192.0.2.1"), MAC: "02:ec:00:00:00:01"}
	if want := `{"vtep":"192.0.2.1","mac":"02:ec:00:00:00:01"}`; string(b.Encode()) != want {
		t.Fatalf("Encode = %s, want %s", b.Encode(), want)
	}
	if got, err := DecodeBinding(b.Encode()); err != nil || got != b {
		t.Fatalf("DecodeBinding(Encode(%+v)) = %+v, %v", b, got, err)
	}
}

func TestDecodeBindingRefuses(t *testing.T) {
	for name, data := range map[string]string{
		"nothing":          ``,
		"no JSON":          `192.0.2.1`,
		"no VTEP":          `{"mac":"02:ec:00:00:00:01"}`,
		"an IPv6 VTEP":     `{"vtep":"fd00::1","mac":"02:ec:00:00:00:01"}`,
		"a mapped VTEP":    `{"vtep":"::ffff:192.0.2.1","mac":"02:ec:00:00:00:01"}`,
		"no MAC":           `{"vtep":"192.0.2.1"}`,
		"a bad MAC":        `{"vtep":"192.0.2.1","mac":"x"}`,
		"a multicast MAC":  `{"vtep":"192.0.2.1","mac":"01:00:5e:00:00:01"}`,
		"an uppercase MAC": `{"vtep":"192.0.2.1","mac":"02:EC:00:00:00:01"}`,
		"another order":    `{"mac":"02:ec:00:00:00:01","vtep":"192.0.2.1"}`,
		"another field":    `{"vtep":"192.0.2.1","mac":"02:ec:00:00:00:01","vni":7}`,
		"white space":      `{"vtep":"192.0.2.1", "mac":"02:ec:00:00:00:01"}`,
		"more after it":    `{"vtep":"192.0.2.1","mac":"02:ec:00:00:00:01"}{}`,
	} {
		if b, err := DecodeBinding([]byte(data)); err == nil {
			t.Errorf("%s: %s decoded as %+v", name, data, b)
		}
	}
}
