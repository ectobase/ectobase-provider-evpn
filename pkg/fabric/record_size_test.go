// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// uidOf is an attachment id as central names one: a UID.
func uidOf(epoch int64) string { return fmt.Sprintf("0b1c2d3e-0000-4000-8000-%012d", epoch) }

func endEpoch(b *Backend, epoch int64) error {
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: uidOf(epoch), Subject: subj, Epoch: epoch})
	return err
}

func promoteEpoch(b *Backend, epoch int64) error {
	_, err := b.Promote(context.Background(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: uidOf(epoch), Subject: subj, Epoch: epoch})
	return err
}

func fenceEpoch(b *Backend, epoch int64) error {
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: epoch, Reason: "HostLost"})
	return err
}

// TestARecordStaysSmall: what the ended epochs of a Machine leave does not pile up,
// also of one that is never delegated: neither those that were released, nor those
// that were fenced, nor targets that were rolled back.
func TestARecordStaysSmall(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, commit(b, uidOf(1), 1, active, nodeA))
	holder := int64(1)
	for e := int64(2); e <= 300; e++ {
		if e%3 == 0 { // a live migration that is given up
			must(t, commit(b, uidOf(e), e, target, nodeB))
			must(t, endEpoch(b, e))
			continue
		}
		if e%2 == 0 {
			must(t, fenceEpoch(b, holder))
		}
		must(t, endEpoch(b, holder))
		must(t, commit(b, uidOf(e), e, active, nodeA))
		holder = e
	}
	s := stored(t, st)
	if len(s.Attachments) > 2 || len(s.Tracker.ReleasedIDs) > 1 || len(s.Tracker.ReleasedTargets) > 1 || s.size() > 2000 {
		t.Fatalf("%d attachments, tombstones %v and %v, %d bytes after 300 epochs", len(s.Attachments), s.Tracker.ReleasedIDs, s.Tracker.ReleasedTargets, s.size())
	}
	expectRoutes(t, rec, route(nodeA, uint32(holder), routes.PrefActive))
}

// TestTheTombstoneOfAnEpochNeverCommitted: a Withdraw that came before any Commit
// leaves its tombstone, which keeps the Commit out until the epoch is over. It
// stays then. A Withdraw of an epoch that is over already leaves none.
func TestTheTombstoneOfAnEpochNeverCommitted(t *testing.T) {
	b, st, _ := newBackend(t)
	must(t, commit(b, uidOf(1), 1, active, nodeA))
	must(t, endEpoch(b, 2))
	refused(t, "the Commit that the Withdraw overtook", commit(b, uidOf(2), 2, active, nodeA), eristatus.ReasonConflict, 0)
	must(t, commit(b, uidOf(5), 5, active, nodeA))
	must(t, endEpoch(b, 3)) // over
	if got := stored(t, st).Tracker.ReleasedIDs; !slices.Equal(got, []string{uidOf(2)}) {
		t.Fatalf("tombstones %v, want that of epoch 2 alone", got)
	}
	refused(t, "the Commit of epoch 3", commit(b, uidOf(3), 3, active, nodeA), eristatus.ReasonStaleEpoch, 0)
}

// TestLateCallsOfADroppedEpoch: a late call of an ended epoch is answered the same
// while the record has the entry and once it is dropped, and changes nothing.
// Epoch 1 was fenced and withdrawn, 2 withdrawn, 3 a target that was rolled back;
// the holder is at 4.
func TestLateCallsOfADroppedEpoch(t *testing.T) {
	stale, fenced := eristatus.ReasonStaleEpoch, eristatus.ReasonFenced
	for _, tc := range []struct {
		name            string
		do              func(b *Backend) error
		kept, afterDrop string // the reason, "" for OK
	}{
		{"Commit, fenced", func(b *Backend) error { return commit(b, uidOf(1), 1, active, nodeA) }, fenced, fenced},
		{"Commit, released", func(b *Backend) error { return commit(b, uidOf(2), 2, active, nodeA) }, stale, stale},
		{"Commit of the target", func(b *Backend) error { return commit(b, uidOf(3), 3, target, nodeA) }, stale, stale},
		{"Commit of a released one as a target", func(b *Backend) error { return commit(b, uidOf(2), 2, target, nodeA) }, stale, stale},
		{"Commit on another host", func(b *Backend) error { return commit(b, uidOf(2), 2, active, nodeB) }, stale, stale},
		{"Promote, fenced", func(b *Backend) error { return promoteEpoch(b, 1) }, fenced, fenced},
		{"Promote, released", func(b *Backend) error { return promoteEpoch(b, 2) }, stale, stale},
		{"Promote of the target", func(b *Backend) error { return promoteEpoch(b, 3) }, stale, stale},
		{"Fence, fenced", func(b *Backend) error { return fenceEpoch(b, 1) }, "", ""},
		{"Withdraw, fenced", func(b *Backend) error { return endEpoch(b, 1) }, "", ""},
		{"Withdraw, released", func(b *Backend) error { return endEpoch(b, 2) }, "", ""},
		{"Withdraw of the target", func(b *Backend) error { return endEpoch(b, 3) }, "", ""},
		// The one that differs (compact): core never sends it.
		{"the id of an ended epoch at a new one", func(b *Backend) error { return commit(b, uidOf(2), 5, active, nodeB) }, eristatus.ReasonConflict, ""},
	} {
		for _, drop := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/dropped=%v", tc.name, drop), func(t *testing.T) {
				b, st, rec := newBackend(t)
				// While a reflector shows a route of a previous leader, the entries stay.
				rec.others = []routes.Route{route(nodeA, 100, routes.PrefActive)}
				must(t, commit(b, uidOf(1), 1, active, nodeA))
				must(t, fenceEpoch(b, 1))
				must(t, endEpoch(b, 1))
				must(t, commit(b, uidOf(2), 2, active, nodeA))
				must(t, commit(b, uidOf(3), 3, target, nodeA))
				must(t, endEpoch(b, 3))
				must(t, endEpoch(b, 2))
				if drop {
					rec.others = nil
				}
				must(t, commit(b, uidOf(4), 4, active, nodeB))
				before := stored(t, st)
				if n := len(before.Attachments); drop && (n != 1 || len(before.Tracker.ReleasedIDs) > 0) || !drop && n != 4 {
					t.Fatalf("%d attachments and tombstones %v before the call", n, before.Tracker.ReleasedIDs)
				}
				want, puts, err := tc.kept, st.puts, tc.do(b)
				if drop {
					want = tc.afterDrop
				}
				if want == "" {
					must(t, err)
				} else {
					refused(t, tc.name, err, want, 0)
				}
				if tc.kept == eristatus.ReasonConflict {
					return
				}
				if st.puts != puts {
					t.Fatalf("the late call wrote the record:\n %+v\nbefore:\n %+v", stored(t, st), before)
				}
				expectRoutes(t, rec, route(nodeB, 4, routes.PrefActive))
			})
		}
	}
}

// TestALateFenceAboveTheDroppedOnes: a Fence of an epoch above the watermark reaches
// the dropped epochs too, and they are FENCED from then on.
func TestALateFenceAboveTheDroppedOnes(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, uidOf(1), 1, active, nodeA))
	must(t, endEpoch(b, 1))
	must(t, commit(b, uidOf(2), 2, active, nodeB))
	must(t, fenceEpoch(b, 1))
	refused(t, "Commit", commit(b, uidOf(1), 1, active, nodeA), eristatus.ReasonFenced, 0)
	expectRoutes(t, rec, route(nodeB, 2, routes.PrefActive))
}

// TestAnEntryStaysWhileItsRouteIsShown: neither the speaker that keeps the route of a
// withdrawn attachment nor a reflector that has it from a previous leader loses the
// entry: a Fence still finds the route by it.
func TestAnEntryStaysWhileItsRouteIsShown(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, commit(b, uidOf(1), 1, active, nodeA))
	must(t, endEpoch(b, 1))
	rec.others = []routes.Route{route(nodeA, 1, routes.PrefActive)}
	must(t, commit(b, uidOf(2), 2, active, nodeB))
	if _, ok := stored(t, st).Attachments[uidOf(1)]; !ok {
		t.Fatal("the entry was dropped while a reflector has its route")
	}
	refused(t, "Fence while the reflector has the route", fenceEpoch(b, 1), "", codes.Unavailable)
	rec.others = nil
	must(t, fenceEpoch(b, 1))
}

// TestAFullRecord: a record that is as large as the API server takes, from before it
// was kept short, shrinks at its next call, whichever that is, and the Machine goes
// on. Its holder may be on a lost host.
func TestAFullRecord(t *testing.T) {
	c, _ := kubetest.Start(t)
	// full is a record of n epochs that were committed and withdrawn, as many as fit,
	// and a holder above them. pad bytes of a tombstone fill what is left.
	const n = 5020
	full := func(pad int) *Subject {
		s := &Subject{MachineID: subj.GetMachineId(), Interface: subj.GetInterface(), Attachments: map[string]evpnv1alpha1.FabricAttachment{},
			Tracker: &subject.SubjectState{Version: 1, Active: n + 1, ActiveID: uidOf(n + 1), Holders: map[string]subject.HolderState{uidOf(n + 1): {Epoch: n + 1, Mode: subject.Active}}}}
		for e := int64(1); e <= n+1; e++ {
			s.Attachments[uidOf(e)] = evpnv1alpha1.FabricAttachment{ID: uidOf(e), Epoch: e, Node: nodeA, MAC: mac, IP: "10.10.0.2", VNI: 10001, Context: gctx, Released: e <= n}
			if e <= n {
				s.Tracker.ReleasedIDs = append(s.Tracker.ReleasedIDs, uidOf(e))
			}
		}
		s.Tracker.ReleasedIDs = append(s.Tracker.ReleasedIDs, strings.Repeat("x", pad))
		return s
	}
	put := func(s *Subject) (*CRDStore, error) {
		st := &CRDStore{Client: c, Namespace: kubetest.Namespace(t, c), LeaderToken: 1}
		_, err := st.Put(context.Background(), s)
		return st, err
	}
	const most = 4000
	pad := sort.Search(most, func(pad int) bool { _, err := put(full(pad + 1)); return err != nil })
	if pad == 0 || pad == most {
		t.Fatalf("%d epochs do not fill the record", n)
	}
	t.Logf("full at %d epochs and %d bytes", n+1, full(pad).size())

	next := func(b *Backend) error { return commit(b, uidOf(n+2), n+2, active, nodeB) }
	for _, tc := range []struct {
		name  string
		calls []func(b *Backend) error
	}{
		{"Fence", []func(b *Backend) error{
			func(b *Backend) error { return fenceEpoch(b, n+1) },
			func(b *Backend) error { return endEpoch(b, n+1) }, next}},
		{"Withdraw", []func(b *Backend) error{func(b *Backend) error { return endEpoch(b, n+1) }, next}},
		{"Commit", []func(b *Backend) error{next}},
		{"Commit of a target", []func(b *Backend) error{
			func(b *Backend) error { return commit(b, uidOf(n+2), n+2, target, nodeB) },
			func(b *Backend) error { return promoteEpoch(b, n+2) }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := put(full(pad))
			must(t, err)
			rec := &recorder{}
			b, err := New(context.Background(), Config{Store: st, Originator: rec})
			must(t, err)
			for i, call := range tc.calls {
				if err := call(b); err != nil {
					t.Fatalf("call %d on the full record: %s %v", i+1, status.Code(err), err)
				}
			}
			expectRoutes(t, rec, route(nodeB, n+2, routes.PrefActive))
			if s := stored(t, st); len(s.Attachments) > 2 || s.size() > pad+2000 {
				t.Fatalf("still %d attachments and %d bytes", len(s.Attachments), s.size())
			}
		})
	}
}

// TestALateWithdrawOfACell: a cell's Withdraw of an epoch that is over writes nothing,
// whether the epoch was committed or not. Nor does central's, while the cell has the
// subject. The record judges it all the same.
func TestALateWithdrawOfACell(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, commit(b, uidOf(5), 5, active, nodeA))
	must(t, endEpoch(b, 5))
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	must(t, m1InA.withdraw(b, 11))
	must(t, m1InA.withdraw(b, 13)) // it overtook its Commit
	must(t, m1InA.commit(b, 14, hostA, nodeA))
	if s := stored(t, st); len(s.Attachments) != 1 || len(s.Tracker.ReleasedIDs) > 0 {
		t.Fatalf("%d attachments and tombstones %v at epoch 14", len(s.Attachments), s.Tracker.ReleasedIDs)
	}
	puts := st.puts
	for _, e := range []int64{11, 12, 13} {
		must(t, m1InA.withdraw(b, e))
		refused(t, "the late Commit", m1InA.commit(b, e, hostA, nodeA), eristatus.ReasonStaleEpoch, 0)
	}
	must(t, endEpoch(b, 5))
	other := m1InA
	other.assignment = "assignment-2"
	if err := other.withdraw(b, 11); err == nil {
		t.Fatal("a Withdraw of a delegation that the subject does not have was OK")
	}
	if st.puts != puts {
		t.Fatalf("a late Withdraw wrote the record: %+v", stored(t, st))
	}
	expectRoutes(t, rec, m1InA.route(14, nodeA))
}

// TestCentralsGivenUpTargets: central's targets that were rolled back stay until the
// next active epoch or the next Fence, as their ids do not name the epoch.
func TestCentralsGivenUpTargets(t *testing.T) {
	b, st, _ := newBackend(t)
	must(t, commit(b, uidOf(1), 1, active, nodeA))
	for e := int64(2); e < 12; e++ {
		must(t, commit(b, uidOf(e), e, target, nodeB))
		must(t, endEpoch(b, e))
	}
	if n := len(stored(t, st).Attachments); n != 11 {
		t.Fatalf("%d attachments, want the holder and 10 targets", n)
	}
	refused(t, "a target that was given up", commit(b, uidOf(5), 5, target, nodeB), eristatus.ReasonConflict, 0)
	must(t, commit(b, uidOf(12), 12, target, nodeB))
	must(t, promoteEpoch(b, 12))
	if n := len(stored(t, st).Attachments); n != 2 {
		t.Fatalf("%d attachments after the next epoch is active, want 2", n)
	}
}
