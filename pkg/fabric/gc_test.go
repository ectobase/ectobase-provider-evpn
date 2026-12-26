// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"testing"
)

// TestSubjectsOfGoneMachinesAreCollected (final review I2): a subject
// whose Machine is gone (a Machine UID is never used again) and whose
// delegation has ended is deleted from the store; one whose delegation stands,
// or whose Machine exists, stays.
func TestSubjectsOfGoneMachinesAreCollected(t *testing.T) {
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	machines := map[string]bool{"kept": true}
	b, err := New(context.Background(), Config{Store: st, Originator: rec,
		Machines: func(context.Context) (map[string]bool, error) { return machines, nil }})
	must(t, err)
	goes, stays, live := runs("gone", "01"), runs("kept", "02"), runs("live", "03")
	machines["gone"], machines["live"] = true, true
	given(t, b, goes, stays, live)
	for _, d := range []delegated{goes, stays, live} {
		must(t, d.commit(b, 11, hostA, nodeA))
	}
	for _, d := range []delegated{goes, stays} {
		must(t, d.withdraw(b, 11))
		must(t, d.release(b))
	}
	delete(machines, "gone")
	delete(machines, "live") // its grants are not gone yet
	b.collect(context.Background())
	for key, want := range map[string]bool{"gone/eth0": false, "kept/eth0": true, "live/eth0": true} {
		s, err := st.Get(context.Background(), key)
		must(t, err)
		if (s != nil) != want {
			t.Fatalf("subject %s stored: %v, want %v", key, s != nil, want)
		}
	}
	if len(rec.routes()) != 2 {
		t.Fatalf("routes %+v, want live's and its IMET", rec.routes())
	}
}
