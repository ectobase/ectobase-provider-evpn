// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// central is what the backend asks for the Machines: m1 exists until it is gone.
type central struct {
	gone  bool
	down  error
	asked int
	// meanwhile runs once, after central looked and before its answer arrives.
	meanwhile func()
}

func (c *central) machines(context.Context) (map[string]bool, error) {
	c.asked++
	if c.down != nil {
		return nil, c.down
	}
	exist := map[string]bool{"m1": !c.gone}
	if f := c.meanwhile; f != nil {
		c.meanwhile = nil
		f()
	}
	return exist, nil
}

// newAsking is a delegating backend that knows a central.
func newAsking(t *testing.T) (*Backend, *central, *countingStore, *recorder) {
	t.Helper()
	c, st, rec := &central{}, &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	b, err := New(context.Background(), Config{Store: st, Originator: rec, Delegation: true, Machines: c.machines})
	must(t, err)
	return b, c, st, rec
}

// m1InB is subj, given to cell-b for the epochs 22 to 30.
var m1InB = delegated{subject: subj, mac: mac, base: 21, end: 30, assignment: "assignment-2", cell: "cell-b"}

// prepare gives d beside the delegation of from, for a live move.
func (d delegated) prepare(b *Backend, from delegated) error {
	_, err := b.Delegate(context.Background(), &networkruntimev1alpha1.DelegateRequest{Subject: d.subject, Delegation: &corev1alpha1.Delegation{
		AssignmentUid: d.assignment, CellUid: d.cell, BaseEpoch: d.base, UpToEpoch: d.end, BaseAttachmentId: d.grant(), Context: gctxOf(d.mac),
		HandoverFromAssignmentUid: from.assignment,
	}})
	return err
}

// commitTarget is commit as a live migration's target.
func (d delegated) commitTarget(b *Backend, epoch int64, h *corev1alpha1.HostIncarnation, node string) error {
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{AttachmentId: d.id(epoch), Subject: d.subject, Epoch: epoch,
		Mode: target, Context: gctxOf(d.mac), Binding: bindingOf(node, d.mac), Host: h, Delegation: d.ref()})
	return err
}

func (d delegated) promote(b *Backend, epoch int64) error {
	_, err := b.Promote(context.Background(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: d.id(epoch), Subject: d.subject, Epoch: epoch, Delegation: d.ref()})
	return err
}

// TestADelegatedSubjectGoesWithItsMachine: the record of an interface that was delegated
// goes once its Machine is gone and every delegation on it ended. One that is active or
// prepared keeps it, whatever central says of the Machine.
func TestADelegatedSubjectGoesWithItsMachine(t *testing.T) {
	ran := func(t *testing.T, b *Backend) {
		must(t, m1InA.give(b))
		must(t, m1InA.commit(b, 11, hostA, nodeA))
		must(t, m1InA.withdraw(b, 11))
	}
	for _, tc := range []struct {
		name string
		do   func(*testing.T, *Backend)
		goes bool
	}{
		{"active", ran, false},
		{"ended", func(t *testing.T, b *Backend) {
			ran(t, b)
			must(t, m1InA.release(b))
		}, true},
		{"prepared", func(t *testing.T, b *Backend) {
			must(t, m1InA.give(b))
			must(t, m1InB.prepare(b, m1InA))
			must(t, m1InA.release(b))
		}, false},
		{"both ended", func(t *testing.T, b *Backend) {
			must(t, m1InA.give(b))
			must(t, m1InB.prepare(b, m1InA))
			must(t, m1InB.release(b))
			must(t, m1InA.release(b))
		}, true},
		// Its cell is lost, and never withdraws the target.
		{"ended by central's Fence, with a target above it", func(t *testing.T, b *Backend) {
			must(t, m1InA.give(b))
			must(t, m1InA.commit(b, 11, hostA, nodeA))
			must(t, m1InB.prepare(b, m1InA))
			must(t, m1InB.commitTarget(b, 22, hostB, nodeB))
			must(t, lost(b, subj, m1InB.base))
			must(t, m1InA.withdraw(b, 11))
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, c, st, rec := newAsking(t)
			assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
			assessFor(t, b, m1InB.cell, targetOf(hostB, nodeB))
			tc.do(t, b)
			b.collect(context.Background())
			if stored(t, st) == nil {
				t.Fatal("collected while its Machine exists")
			}
			c.gone = true
			b.collect(context.Background())
			if s := stored(t, st); (s == nil) != tc.goes {
				t.Fatalf("stored %+v, collected want %v", s, tc.goes)
			}
			expectRoutes(t, rec)
		})
	}
}

// goneAndDropped is a backend that had the two delegations of a Machine, one after the
// other. Both ended, the Machine is gone, and so is its record.
func goneAndDropped(t *testing.T) (*Backend, *central, *countingStore, *recorder) {
	t.Helper()
	b, c, st, rec := newAsking(t)
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	assessFor(t, b, m1InB.cell, targetOf(hostB, nodeB))
	must(t, m1InA.give(b))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	must(t, m1InA.withdraw(b, 11))
	must(t, m1InA.release(b))
	must(t, m1InB.give(b))
	must(t, m1InB.release(b))
	c.gone = true
	b.collect(context.Background())
	if s := stored(t, st); s != nil {
		t.Fatalf("the record of a gone Machine stays: %+v", s)
	}
	return b, c, st, rec
}

// TestLateCallsForAGoneMachine: the record went with its Machine. Every late call gets the
// answer that ends it, stores nothing and originates nothing. Core takes DELEGATION_ENDED
// as done, and NOT_DELEGATED not: a cell that comes back would ask for ever.
func TestLateCallsForAGoneMachine(t *testing.T) {
	for what, call := range map[string]func(*Backend) error{
		"a cell's Commit":    func(b *Backend) error { return m1InA.commit(b, 11, hostA, nodeA) },
		"a cell's Promote":   func(b *Backend) error { return m1InA.promote(b, 11) },
		"a cell's Withdraw":  func(b *Backend) error { return m1InA.withdraw(b, 11) },
		"a cell's Fence":     func(b *Backend) error { return m1InA.fence(b, 11) },
		"central's Delegate": func(b *Backend) error { return m1InA.give(b) },
	} {
		t.Run(what, func(t *testing.T) {
			b, _, st, rec := goneAndDropped(t)
			refused(t, what, call(b), eristatus.ReasonDelegationEnded, 0)
			if s := stored(t, st); s != nil {
				t.Errorf("it stored %+v", s)
			}
			expectRoutes(t, rec)
		})
	}
	t.Run("central's release", func(t *testing.T) {
		b, _, st, rec := goneAndDropped(t)
		must(t, m1InA.release(b))
		expectRoutes(t, rec)
		b.collect(context.Background())
		if s := stored(t, st); s != nil {
			t.Errorf("what it stored is not collected: %+v", s)
		}
	})
}

// TestALateDelegateAfterAnotherLateCall: a late call of central's that names no delegation,
// or an older one, makes a record again, which says nothing of the delegations on the one
// that is gone. The late Delegate finds that record. It is refused all the same, and the
// cell's old Commit announces nothing.
func TestALateDelegateAfterAnotherLateCall(t *testing.T) {
	for what, call := range map[string]func(*Backend) error{
		"a Fence of an epoch before the delegations": func(b *Backend) error { return lost(b, subj, 5) },
		"the release of the older delegation":        func(b *Backend) error { return m1InA.release(b) },
	} {
		t.Run(what, func(t *testing.T) {
			b, _, st, rec := goneAndDropped(t)
			must(t, call(b))
			if stored(t, st) == nil {
				t.Fatal("it made no record: the case is not reached")
			}
			refused(t, "the late Delegate", m1InB.give(b), eristatus.ReasonDelegationEnded, 0)
			if err := m1InB.commit(b, 22, hostB, nodeB); err == nil {
				t.Error("the cell's old Commit is accepted")
			}
			expectRoutes(t, rec)
			b.collect(context.Background())
			if s := stored(t, st); s != nil {
				t.Errorf("left behind: %+v", s)
			}
		})
	}
}

// TestCentralIsAskedOnlyWhereItDecides: central is asked before a delegation that is new to
// the record is accepted, and before a cell is told NOT_DELEGATED. A cell whose delegation
// is on record never waits for central.
func TestCentralIsAskedOnlyWhereItDecides(t *testing.T) {
	b, c, st, _ := newAsking(t)
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	asks := func(what string, want int, call func() error, reason string, code codes.Code) {
		t.Helper()
		before := c.asked
		if err := call(); reason == "" && code == codes.OK {
			must(t, err)
		} else {
			refused(t, what, err, reason, code)
		}
		if n := c.asked - before; n != want {
			t.Errorf("%s asks central %d times, want %d", what, n, want)
		}
	}
	commit := func() error { return m1InA.commit(b, 11, hostA, nodeA) }
	give := func() error { return m1InA.give(b) }

	asks("a cell's Commit without a delegation", 1, commit, eristatus.ReasonNotDelegated, codes.OK)
	c.down = errors.New("central is down")
	asks("the same without central", 1, commit, "", codes.Unavailable)
	asks("a new delegation without central", 1, give, "", codes.Unavailable)
	if s := stored(t, st); s != nil {
		t.Fatalf("stored without central's answer: %+v", s)
	}
	c.down = nil
	asks("a new delegation", 1, give, "", codes.OK)

	c.down = errors.New("central is down")
	asks("the same delegation again", 0, give, "", codes.OK)
	asks("the cell's Commit", 0, commit, "", codes.OK)
	asks("the cell's Fence", 0, func() error { return m1InA.fence(b, 11) }, "", codes.OK)
	asks("the cell's Withdraw", 0, func() error { return m1InA.withdraw(b, 11) }, "", codes.OK)
	asks("a prepared delegation without central", 1, func() error { return m1InB.prepare(b, m1InA) }, "", codes.Unavailable)
	c.down = nil
	asks("a prepared delegation", 1, func() error { return m1InB.prepare(b, m1InA) }, "", codes.OK)
	c.down = errors.New("central is down")
	asks("the same prepared delegation again", 0, func() error { return m1InB.prepare(b, m1InA) }, "", codes.OK)
	asks("a refused delegation", 0, func() error {
		third := m1InB
		third.assignment, third.base, third.end = "assignment-3", 5, 9
		return third.give(b)
	}, eristatus.ReasonDelegatedToAnother, codes.OK)
}

// TestTheMachineGoesWhileCentralIsAsked: central said that the Machine exists, and it is
// deleted before that answer is used. The record stays while the question is open: it is
// what judges the call then.
func TestTheMachineGoesWhileCentralIsAsked(t *testing.T) {
	b, c, st, rec := newAsking(t)
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.give(b))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	must(t, m1InA.withdraw(b, 11))
	must(t, m1InA.release(b))
	first := stored(t, st)
	c.meanwhile = func() {
		c.gone = true
		b.collect(context.Background())
		if stored(t, st) == nil {
			t.Error("collected while a question about it is open")
		}
	}
	must(t, m1InB.give(b))
	if s := stored(t, st); s == nil || s.Tracker.FencedUpTo < first.Tracker.FencedUpTo {
		t.Fatalf("after the Delegate: %+v, want the epochs of %+v kept", s, first)
	}
	refused(t, "the late Commit of the first cell", m1InA.commit(b, 11, hostA, nodeA), eristatus.ReasonDelegatedToAnother, 0)
	expectRoutes(t, rec)

	must(t, m1InB.release(b))
	b.collect(context.Background())
	if s := stored(t, st); s != nil {
		t.Fatalf("not collected once the question is answered: %+v", s)
	}
}

// TestTheRecordIsJudgedAgainAfterCentral: while a cell's call waits for central, its
// delegation is accepted after all, and then the Machine goes. The record judges the call:
// a DELEGATION_ENDED would count as done, and the holder would stay for good.
func TestTheRecordIsJudgedAgainAfterCentral(t *testing.T) {
	b, c, st, rec := newAsking(t)
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	late := func() {
		must(t, m1InA.give(b))
		must(t, m1InA.commit(b, 11, hostA, nodeA))
	}
	c.gone = true // as the first call is told
	c.meanwhile = func() {
		c.gone = false
		late()
	}
	must(t, m1InA.withdraw(b, 11))
	if a := stored(t, st).Attachments[m1InA.id(11)]; !a.Released {
		t.Errorf("the cell takes it as withdrawn, and it is not: %+v", a)
	}
	expectRoutes(t, rec)
}

// TestCentralsFenceEndsAPreparedTarget: central's Fence at the base epoch of a prepared
// delegation ends its target too, whose epoch lies above. The route goes, also one that a
// previous leader left at a reflector, however often the Fence is repeated. Nobody
// withdraws the target any more, and its entry goes with the next epoch.
func TestCentralsFenceEndsAPreparedTarget(t *testing.T) {
	b, st, rec := newDelegating(t)
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	assessFor(t, b, m1InB.cell, targetOf(hostB, nodeB))
	must(t, m1InA.give(b))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	must(t, m1InB.prepare(b, m1InA))
	must(t, m1InB.commitTarget(b, 22, hostB, nodeB))
	rec.others = []routes.Route{m1InB.route(22, nodeB)}
	for range 2 {
		refused(t, "the Fence while a reflector has the target's route", lost(b, subj, m1InB.base), "", codes.Unavailable)
		expectRoutes(t, rec)
	}
	rec.others = nil
	must(t, lost(b, subj, m1InB.base))
	if a := stored(t, st).Attachments[m1InB.id(22)]; !a.Released {
		t.Fatalf("the target's entry after the Fence: %+v", a)
	}

	next := delegated{subject: subj, mac: mac, base: 31, end: 40, assignment: "assignment-3", cell: m1InA.cell}
	must(t, next.give(b))
	must(t, next.commit(b, 32, hostA, nodeA))
	expectRoutes(t, rec, next.route(32, nodeA))
	must(t, next.fence(b, 32))
	if _, ok := stored(t, st).Attachments[m1InB.id(22)]; ok {
		t.Error("the target's entry stays")
	}
}
