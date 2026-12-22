// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"context"
	"testing"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// TestInstanceIDIsTheProcess: every endpoint of a process names the same
// instance, in GetInfo and Probe, ready or not. That another process names
// another is the id's 128 random bits.
func TestInstanceIDIsTheProcess(t *testing.T) {
	ctx, ids := context.Background(), map[string]bool{}
	for _, s := range []*Server{{}, {Ready: func(context.Context) error { return context.Canceled }}} {
		info, err := s.GetInfo(ctx, &identityv1alpha1.GetInfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		probe, err := s.Probe(ctx, &identityv1alpha1.ProbeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		ids[info.GetInstanceId()], ids[probe.GetInstanceId()] = true, true
	}
	if len(ids) != 1 || ids[""] {
		t.Fatalf("instance ids %v, want one", ids)
	}
}
