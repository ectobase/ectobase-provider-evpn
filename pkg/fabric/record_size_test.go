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

// TestARecordStaysSmall: what the ended epochs of a Machine leave does not pile up:
// neither those that were released, nor those that were fenced, nor targets that were
// rolled back.
func TestARecordStaysSmall(t *testing.T) {
	b, st, rec := newBackend(t)
	long := m1InA
	long.end = 1000
	given(t, b, long)
	must(t, long.commit(b, 11, hostA, nodeA))
	holder := int64(11)
	for e := int64(12); e <= 310; e++ {
		if e%3 == 0 { // a live migration that is given up
			must(t, long.commitTarget(b, e, hostB, nodeB))
			must(t, long.withdraw(b, e))
			continue
		}
		if e%2 == 0 {
			must(t, long.fence(b, holder))
		}
		must(t, long.withdraw(b, holder))
		must(t, long.commit(b, e, hostA, nodeA))
		holder = e
	}
	s := stored(t, st)
	if len(s.Attachments) > 2 || len(s.Tracker.ReleasedIDs) > 1 || len(s.Tracker.ReleasedTargets) > 1 || s.size() > 2000 {
		t.Fatalf("%d attachments, tombstones %v and %v, %d bytes after 300 epochs", len(s.Attachments), s.Tracker.ReleasedIDs, s.Tracker.ReleasedTargets, s.size())
	}
	expectRoutes(t, rec, route(nodeA, uint32(holder), routes.PrefActive))
}

// TestTheTombstoneOfAnEpochNeverCommitted: a Withdraw that came before any Commit
// leaves its tombstone, which keeps the Commit out until the epoch is over. It goes
// then. A Withdraw of an epoch that is over already leaves none.
func TestTheTombstoneOfAnEpochNeverCommitted(t *testing.T) {
	b, st, _ := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, m1InA.withdraw(b, 12))
	must(t, m1InA.fence(b, 11))
	refused(t, "the Commit that the Withdraw overtook", commit(b, 12, active, nodeA), eristatus.ReasonConflict, 0)
	if got := stored(t, st).Tracker.ReleasedIDs; !slices.Equal(got, []string{m1InA.id(12)}) {
		t.Fatalf("tombstones %v, want that of epoch 12", got)
	}
	must(t, commit(b, 15, active, nodeA))
	must(t, m1InA.withdraw(b, 13)) // over
	if got := stored(t, st).Tracker.ReleasedIDs; len(got) > 0 {
		t.Fatalf("tombstones %v, want none", got)
	}
	refused(t, "the Commit that the Withdraw overtook, once more", commit(b, 12, active, nodeA), eristatus.ReasonStaleEpoch, 0)
	refused(t, "the Commit of epoch 13", commit(b, 13, active, nodeA), eristatus.ReasonStaleEpoch, 0)
}

// TestLateCallsOfADroppedEpoch: a late call of an ended epoch is answered the same
// while the record has the entry and once it is dropped, and changes nothing.
// Epoch 11 was fenced and withdrawn, 12 withdrawn, 13 a target that was rolled back;
// the holder is at 14.
func TestLateCallsOfADroppedEpoch(t *testing.T) {
	stale, fenced := eristatus.ReasonStaleEpoch, eristatus.ReasonFenced
	for _, tc := range []struct {
		name string
		do   func(b *Backend) error
		want string // the reason, "" for OK
	}{
		{"Commit, fenced", func(b *Backend) error { return commit(b, 11, active, nodeA) }, fenced},
		{"Commit, released", func(b *Backend) error { return commit(b, 12, active, nodeA) }, stale},
		{"Commit of the target", func(b *Backend) error { return commit(b, 13, target, nodeA) }, stale},
		{"Commit of a released one as a target", func(b *Backend) error { return commit(b, 12, target, nodeA) }, stale},
		{"Commit on another host", func(b *Backend) error { return commit(b, 12, active, nodeB) }, stale},
		{"Promote, fenced", func(b *Backend) error { return m1InA.promote(b, 11) }, fenced},
		{"Promote, released", func(b *Backend) error { return m1InA.promote(b, 12) }, stale},
		{"Promote of the target", func(b *Backend) error { return m1InA.promote(b, 13) }, stale},
		{"Fence, fenced", func(b *Backend) error { return m1InA.fence(b, 11) }, ""},
		{"Withdraw, fenced", func(b *Backend) error { return m1InA.withdraw(b, 11) }, ""},
		{"Withdraw, released", func(b *Backend) error { return m1InA.withdraw(b, 12) }, ""},
		{"Withdraw of the target", func(b *Backend) error { return m1InA.withdraw(b, 13) }, ""},
	} {
		for _, drop := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/dropped=%v", tc.name, drop), func(t *testing.T) {
				b, st, rec := newBackend(t)
				given(t, b, m1InA)
				// While a reflector shows a route of a previous leader, the entries stay.
				rec.others = []routes.Route{route(nodeA, 100, routes.PrefActive)}
				must(t, commit(b, 11, active, nodeA))
				must(t, m1InA.fence(b, 11))
				must(t, m1InA.withdraw(b, 11))
				must(t, commit(b, 12, active, nodeA))
				must(t, commit(b, 13, target, nodeA))
				must(t, m1InA.withdraw(b, 13))
				must(t, m1InA.withdraw(b, 12))
				if drop {
					rec.others = nil
				}
				must(t, commit(b, 14, active, nodeB))
				before := stored(t, st)
				if n := len(before.Attachments); drop && (n != 1 || len(before.Tracker.ReleasedIDs) > 0) || !drop && n != 4 {
					t.Fatalf("%d attachments and tombstones %v before the call", n, before.Tracker.ReleasedIDs)
				}
				puts, err := st.puts, tc.do(b)
				if tc.want == "" {
					must(t, err)
				} else {
					refused(t, tc.name, err, tc.want, 0)
				}
				if st.puts != puts {
					t.Fatalf("the late call wrote the record:\n %+v\nbefore:\n %+v", stored(t, st), before)
				}
				expectRoutes(t, rec, route(nodeB, 14, routes.PrefActive))
			})
		}
	}
}

// TestALateFenceAboveTheDroppedOnes: a Fence of an epoch above the watermark reaches
// the dropped epochs too, and they are FENCED from then on.
func TestALateFenceAboveTheDroppedOnes(t *testing.T) {
	b, _, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, m1InA.withdraw(b, 11))
	must(t, commit(b, 12, active, nodeB))
	must(t, m1InA.fence(b, 11))
	refused(t, "Commit", commit(b, 11, active, nodeA), eristatus.ReasonFenced, 0)
	expectRoutes(t, rec, route(nodeB, 12, routes.PrefActive))
}

// TestAnEntryStaysWhileItsRouteIsShown: neither the speaker that keeps the route of a
// withdrawn attachment nor a reflector that has it from a previous leader loses the
// entry: a Fence still finds the route by it.
func TestAnEntryStaysWhileItsRouteIsShown(t *testing.T) {
	b, st, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, m1InA.withdraw(b, 11))
	rec.others = []routes.Route{route(nodeA, 11, routes.PrefActive)}
	must(t, commit(b, 12, active, nodeB))
	if _, ok := stored(t, st).Attachments[m1InA.id(11)]; !ok {
		t.Fatal("the entry was dropped while a reflector has its route")
	}
	refused(t, "Fence while the reflector has the route", m1InA.fence(b, 11), "", codes.Unavailable)
	rec.others = nil
	must(t, m1InA.fence(b, 11))
}

// TestAFullRecord: a record that is as large as the API server takes, from before it
// was kept short, shrinks at its next call, whichever that is, and the Machine goes
// on. Its holder may be on a lost host.
func TestAFullRecord(t *testing.T) {
	c, _ := kubetest.Start(t)
	// full is a record of n epochs that were committed and withdrawn, as many as fit,
	// and a holder above them. pad bytes of a tombstone fill what is left.
	long := m1InA
	long.end = 1 << 20
	given := func() *subject.SubjectState {
		b, st, _ := newBackend(t)
		must(t, long.give(b))
		return stored(t, st).Tracker
	}()
	full := func(n, pad int) *Subject {
		last := long.base + int64(n) + 1
		s := &Subject{MachineID: subj.GetMachineId(), Interface: subj.GetInterface(), Attachments: map[string]evpnv1alpha1.FabricAttachment{},
			Tracker: &subject.SubjectState{Version: given.Version, Delegation: given.Delegation, Active: last, ActiveID: long.id(last),
				Holders: map[string]subject.HolderState{long.id(last): {Epoch: last, Mode: subject.Active}}}}
		for e := long.base + 1; e <= last; e++ {
			s.Attachments[long.id(e)] = evpnv1alpha1.FabricAttachment{ID: long.id(e), Epoch: e, Node: nodeA, MAC: mac, IP: "10.10.0.2", VNI: 10001, Context: gctx, Released: e < last}
			if e < last {
				s.Tracker.ReleasedIDs = append(s.Tracker.ReleasedIDs, long.id(e))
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
	const most, mostPad = 20000, 4000
	n := sort.Search(most, func(n int) bool { _, err := put(full(n+1, 0)); return err != nil })
	if n == 0 || n == most {
		t.Fatalf("no record of 1 to %d epochs is full", most)
	}
	pad := sort.Search(mostPad, func(pad int) bool { _, err := put(full(n, pad+1)); return err != nil })
	if pad == mostPad {
		t.Fatalf("%d epochs do not fill the record", n)
	}
	last := long.base + int64(n) + 1
	t.Logf("full at %d epochs and %d bytes", n+1, full(n, pad).size())

	next := func(b *Backend) error { return long.commit(b, last+1, hostB, nodeB) }
	for _, tc := range []struct {
		name  string
		calls []func(b *Backend) error
	}{
		{"Fence", []func(b *Backend) error{
			func(b *Backend) error { return long.fence(b, last) },
			func(b *Backend) error { return long.withdraw(b, last) }, next}},
		{"Withdraw", []func(b *Backend) error{func(b *Backend) error { return long.withdraw(b, last) }, next}},
		{"central's release", []func(b *Backend) error{long.release}},
		{"Commit of a target", []func(b *Backend) error{
			func(b *Backend) error { return long.commitTarget(b, last+1, hostB, nodeB) },
			func(b *Backend) error { return long.promote(b, last+1) }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := put(full(n, pad))
			must(t, err)
			rec := &recorder{}
			b := restarted(t, st, rec)
			knowsHosts(t, b, long.cell)
			for i, call := range tc.calls {
				if err := call(b); err != nil {
					t.Fatalf("call %d on the full record: %s %v", i+1, status.Code(err), err)
				}
			}
			if tc.name == "central's release" {
				expectRoutes(t, rec)
			} else {
				expectRoutes(t, rec, long.route(uint32(last+1), nodeB))
			}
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
	b, st, rec := newBackend(t)
	first := delegated{subject: subj, mac: mac, base: 1, end: 9, assignment: "assignment-0", cell: m1InA.cell}
	given(t, b, first)
	must(t, first.commit(b, 5, hostA, nodeA))
	must(t, first.withdraw(b, 5))
	must(t, first.release(b))
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	must(t, m1InA.withdraw(b, 11))
	must(t, m1InA.withdraw(b, 13)) // it overtook its Commit
	must(t, m1InA.commit(b, 14, hostA, nodeA))
	if s := stored(t, st); len(s.Attachments) != 1 || !slices.Equal(s.Tracker.ReleasedIDs, []string{first.grant()}) {
		t.Fatalf("%d attachments and tombstones %v at epoch 14", len(s.Attachments), s.Tracker.ReleasedIDs)
	}
	puts := st.puts
	for _, e := range []int64{11, 12, 13} {
		must(t, m1InA.withdraw(b, e))
		refused(t, "the late Commit", m1InA.commit(b, e, hostA, nodeA), eristatus.ReasonStaleEpoch, 0)
	}
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: first.id(5), Subject: subj, Epoch: 5})
	must(t, err)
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

// TestTargetsGivenUp: a cell's targets that were rolled back stay until the next epoch
// is active or the next Fence, and none of them comes back.
func TestTargetsGivenUp(t *testing.T) {
	b, st, _ := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	for e := int64(12); e < 18; e++ {
		must(t, commit(b, e, target, nodeB))
		must(t, m1InA.withdraw(b, e))
	}
	if n := len(stored(t, st).Attachments); n != 7 {
		t.Fatalf("%d attachments, want the holder and 6 targets", n)
	}
	refused(t, "a target that was given up", commit(b, 15, target, nodeB), eristatus.ReasonConflict, 0)
	must(t, commit(b, 18, target, nodeB))
	must(t, m1InA.promote(b, 18))
	if n := len(stored(t, st).Attachments); n != 2 {
		t.Fatalf("%d attachments after the next epoch is active, want 2", n)
	}
}

// TestAStoredHolderWithoutADelegation: a record may still have a holder from before
// only cells had any. Its route comes back with the provider, and nothing is asked
// for it again. It keeps the subject from every cell until a Withdraw or a Fence,
// neither of which names a delegation.
func TestAStoredHolderWithoutADelegation(t *testing.T) {
	for name, end := range map[string]func(b *Backend) error{
		"Withdraw": func(b *Backend) error {
			_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "old", Subject: subj, Epoch: 1})
			return err
		},
		"Fence": func(b *Backend) error { return lost(b, subj, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			_, st, rec := newBackend(t)
			_, err := st.Put(context.Background(), &Subject{MachineID: subj.GetMachineId(), Interface: subj.GetInterface(),
				Attachments: map[string]evpnv1alpha1.FabricAttachment{"old": {ID: "old", Epoch: 1, Node: nodeA, MAC: mac, IP: "10.10.0.2", VNI: 10001, Context: gctx}},
				Tracker:     &subject.SubjectState{Version: 1, Active: 1, ActiveID: "old", Holders: map[string]subject.HolderState{"old": {Epoch: 1, Mode: subject.Active}}}})
			must(t, err)
			b := restarted(t, st, rec)
			expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
			refused(t, "Delegate beside it", m1InA.give(b), eristatus.ReasonInUse, 0)
			expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
			must(t, end(b))
			expectRoutes(t, rec)
			given(t, b, m1InA)
			must(t, commit(b, 11, active, nodeB))
			expectRoutes(t, rec, route(nodeB, 11, routes.PrefActive))
		})
	}
}
