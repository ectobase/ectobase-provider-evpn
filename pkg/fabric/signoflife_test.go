// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// TestARepeatedCommitIsNoSignOfLife: an interface recovered onto the host that
// had been lost, which ended the host's address fences. The host is lost again,
// and another Machine's Fence comes first. The interface is resynced: its Commit
// is repeated, by the same backend or by one started since. That tells nothing
// of the host, so the new address fence stands. Fenced itself, and with its next
// epoch committed there, it does tell, and every address fence of the host ends.
func TestARepeatedCommitIsNoSignOfLife(t *testing.T) {
	third := &corev1alpha1.NetworkSubject{MachineId: "m3", Interface: "eth0"}
	for _, restart := range []bool{false, true} {
		for name, of := range map[string]struct {
			first  int64 // the epoch lost with the host the first time
			assess func(*testing.T, *Backend)
			commit func(*Backend, int64) error
			fence  func(*Backend, int64) error
		}{
			"central": {1,
				func(t *testing.T, b *Backend) { assess(t, b, targetOf(hostA, nodeA)) },
				func(b *Backend, epoch int64) error {
					_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{AttachmentId: fmt.Sprintf("a%d", epoch), Subject: subj, Epoch: epoch,
						Mode: active, Context: gctx, Binding: bindingOf(nodeA, mac), Host: hostA})
					return err
				},
				func(b *Backend, epoch int64) error { return lost(b, subj, epoch, nodeA) }},
			"a cell": {11,
				func(t *testing.T, b *Backend) {
					if b.x.subjects["m1/eth0"] == nil {
						must(t, m1InA.give(b))
					}
					assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
				},
				func(b *Backend, epoch int64) error { return m1InA.commit(b, epoch, hostA, nodeA) },
				func(b *Backend, epoch int64) error { return m1InA.fence(b, epoch, nodeA) }},
		} {
			t.Run(fmt.Sprintf("%s, restart %v", name, restart), func(t *testing.T) {
				b, st, rec := newDelegating(t)
				of.assess(t, b)
				on := func(epoch int64) routes.Route { return m1InA.route(uint32(epoch), nodeA) }
				must(t, of.commit(b, of.first))
				other := bystander(t, b, nodeA)
				must(t, of.fence(b, of.first))
				expectRoutes(t, rec)
				must(t, of.commit(b, of.first+1))
				expectRoutes(t, rec, on(of.first+1), other)

				must(t, lost(b, third, 1, nodeA))
				expectRoutes(t, rec)
				if restart {
					b = restarted(t, st, rec)
					of.assess(t, b)
				}
				for range 2 {
					must(t, of.commit(b, of.first+1))
					expectRoutes(t, rec)
				}

				must(t, of.fence(b, of.first+1))
				must(t, of.commit(b, of.first+2))
				expectRoutes(t, rec, on(of.first+2), other)
			})
		}
	}
}

// TestASignOfLifeIsNotLost: the Commit that shows the host alive is recorded
// only after the other subjects' address fences ended, so one that failed in
// between, and is repeated at the next leader, still ends the rest.
func TestASignOfLifeIsNotLost(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	other := bystander(t, b, nodeA)
	must(t, m1InA.fence(b, 11, nodeA))
	must(t, lost(b, &corev1alpha1.NetworkSubject{MachineId: "m3", Interface: "eth0"}, 1, nodeA))

	for _, failing := range []string{"m3/eth0", "m1/eth0"} {
		st.failOf = failing
		refused(t, "the Commit while "+failing+" cannot be stored", m1InA.commit(b, 12, hostA, nodeA), "", codes.Unavailable)
		st.failOf = ""
		b = restarted(t, st, rec)
		expectRoutes(t, rec)
		assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	}
	must(t, m1InA.commit(b, 12, hostA, nodeA))
	expectRoutes(t, rec, m1InA.route(12, nodeA), other)
}

// TestALaterFenceLastsItsOwnDuration: a Fence of a later epoch with an address
// that is cut off already starts its time anew; the same Fence repeated does
// not.
func TestALaterFenceLastsItsOwnDuration(t *testing.T) {
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	b, err := New(context.Background(), Config{Store: st, Originator: rec, AddressFenceDuration: time.Hour, Now: func() time.Time { return now }})
	must(t, err)
	must(t, commit(b, "a1", 1, active, nodeA))
	other := bystander(t, b, nodeA)
	must(t, lost(b, subj, 1, nodeA))
	now = now.Add(40 * time.Minute)
	must(t, lost(b, subj, 2, nodeA))
	now = now.Add(40 * time.Minute)
	must(t, lost(b, subj, 2, nodeA))
	b.resync(context.Background())
	expectRoutes(t, rec)
	if err := commit(b, "a2", 2, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced {
		t.Fatalf("the Commit of the later fenced epoch: %v, want FENCED", err)
	}
	now = now.Add(20 * time.Minute)
	b.resync(context.Background())
	expectRoutes(t, rec, other)
}
