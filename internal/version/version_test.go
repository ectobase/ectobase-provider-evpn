// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package version

import "testing"

func TestProvider(t *testing.T) {
	if Provider != "evpn.ectobase.dev" {
		t.Fatalf("Provider = %q, want evpn.ectobase.dev", Provider)
	}
	if Version == "" {
		t.Fatal("Version is empty")
	}
}
