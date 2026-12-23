// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// newDelegating is a backend that central may delegate subjects of.
func newDelegating(t *testing.T) (*Backend, *countingStore, *recorder) {
	t.Helper()
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	return restarted(t, st, rec), st, rec
}

// restarted is another process's backend on the same store.
func restarted(t *testing.T, st Store, rec Originator) *Backend {
	t.Helper()
	b, err := New(context.Background(), Config{Store: st, Originator: rec, Delegation: true})
	must(t, err)
	return b
}

// delegated is one interface given to a cell: the epochs base+1 to end.
type delegated struct {
	subject    *corev1alpha1.NetworkSubject
	mac        string
	base, end  int64
	assignment string
	cell       string
}

// m1InA is subj, given to cell-a for the epochs 11 to 20.
var m1InA = delegated{subject: subj, mac: mac, base: 10, end: 20, assignment: "assignment-1", cell: "cell-a"}

func (d delegated) grant() string { return "grant-" + d.assignment }

func (d delegated) id(epoch int64) string { return fmt.Sprintf("%s.%d", d.grant(), epoch) }

func (d delegated) ref() *corev1alpha1.DelegationRef {
	return &corev1alpha1.DelegationRef{AssignmentUid: d.assignment, CellUid: d.cell}
}

func (d delegated) ends() *corev1alpha1.EndedDelegation {
	return &corev1alpha1.EndedDelegation{AssignmentUid: d.assignment, UpToEpoch: d.end}
}

func (d delegated) give(b *Backend) error {
	_, err := b.Delegate(context.Background(), &networkruntimev1alpha1.DelegateRequest{Subject: d.subject, Delegation: &corev1alpha1.Delegation{
		AssignmentUid: d.assignment, CellUid: d.cell, BaseEpoch: d.base, UpToEpoch: d.end, BaseAttachmentId: d.grant(), Context: gctxOf(d.mac),
	}})
	return err
}

func (d delegated) commit(b *Backend, epoch int64, h *corev1alpha1.HostIncarnation, node string) error {
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{AttachmentId: d.id(epoch), Subject: d.subject, Epoch: epoch, Mode: active,
		Context: gctxOf(d.mac), Binding: bindingOf(node, d.mac), Host: h, Delegation: d.ref()})
	return err
}

func (d delegated) withdraw(b *Backend, epoch int64) error {
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: d.id(epoch), Subject: d.subject, Epoch: epoch, Delegation: d.ref()})
	return err
}

func (d delegated) fence(b *Backend, upTo int64, addrs ...string) error {
	resp, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: d.subject, UpToEpoch: upTo, Reason: "HostLost", HostAddresses: addrs, Delegation: d.ref()})
	if why := resp.GetHostNotCutOff(); why != "" {
		return errors.New("the host was not cut off: " + why)
	}
	return err
}

func (d delegated) unfence(b *Backend) error {
	_, err := b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: d.subject, Delegation: d.ref()})
	return err
}

// release is central's release of the whole range.
func (d delegated) release(b *Backend) error {
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: d.grant(), Subject: d.subject, Epoch: d.base, EndsDelegation: d.ends()})
	return err
}

func (d delegated) route(epoch uint32, node string) routes.Route {
	return routes.Route{Kind: routes.MACIP, VNI: 10001, Node: node, MAC: d.mac, IP: "10.10.0.2", LocalPref: routes.PrefActive, Epoch: epoch}
}

// assessFor tells b the hosts of cell.
func assessFor(t *testing.T, b *Backend, cell string, hosts ...*corev1alpha1.HostTarget) []*corev1alpha1.HostReadiness {
	t.Helper()
	resp, err := b.AssessHosts(context.Background(), &networkruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: hosts})
	must(t, err)
	return resp.GetHosts()
}

// refused checks that err has reason, or, without one, code.
func refused(t *testing.T, what string, err error, reason string, code codes.Code) {
	t.Helper()
	if err == nil || eristatus.Reason(err) != reason || reason == "" && status.Code(err) != code {
		t.Fatalf("%s: %v, want %s %v", what, err, reason, code)
	}
}

// bystander is an attachment of another Machine on node: what an address
// fence cuts off, and nothing else does.
func bystander(t *testing.T, b *Backend, node string) routes.Route {
	t.Helper()
	must(t, commitOf(b, "bystander", "b0f", node))
	return routes.Route{Kind: routes.MACIP, VNI: 10001, Node: node, MAC: "02:ec:00:00:00:0f", IP: "10.10.0.2", LocalPref: routes.PrefActive, Epoch: 1}
}

func stored(t *testing.T, st Store) *Subject {
	t.Helper()
	s, err := st.Get(context.Background(), "m1/eth0")
	must(t, err)
	return s
}

// TestDelegationIsASwitch: without Config.Delegation the capability is not
// advertised and Delegate is Unimplemented, but a delegation that is on
// record is judged all the same: central's Commit does not get past it.
func TestDelegationIsASwitch(t *testing.T) {
	b, st, rec := newDelegating(t)
	off, err := New(context.Background(), Config{Store: NewMemoryStore(), Originator: &recorder{}})
	must(t, err)
	for want, b := range map[string]*Backend{"true": b, "": off} {
		info, err := b.identity.GetInfo(context.Background(), &identityv1alpha1.GetInfoRequest{})
		must(t, err)
		if got := info.GetCapabilities()[capability.Delegation]; got != want {
			t.Errorf("%s = %q, want %q", capability.Delegation, got, want)
		}
	}
	refused(t, "Delegate with the switch off", m1InA.give(off), "", codes.Unimplemented)

	must(t, m1InA.give(b))
	off, err = New(context.Background(), Config{Store: st, Originator: rec})
	must(t, err)
	refused(t, "central's Commit", commit(off, "a11", 11, active, nodeA), eristatus.ReasonDelegatedToAnother, 0)
}

// TestADelegationIsStoredWithTheSubject: Delegate and a cell's Commit are one
// write each, before their answer; a write that failed leaves nothing, and a
// repeated call writes nothing.
func TestADelegationIsStoredWithTheSubject(t *testing.T) {
	b, st, rec := newDelegating(t)
	st.Fail = errors.New("apiserver down")
	refused(t, "Delegate while the store fails", m1InA.give(b), "", codes.Unavailable)
	st.Fail = nil
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	refused(t, "Commit after the failed Delegate", m1InA.commit(b, 11, hostA, nodeA), eristatus.ReasonNotDelegated, 0)

	puts := st.puts
	for range 2 {
		must(t, m1InA.give(b))
	}
	if st.puts != puts+1 {
		t.Fatalf("Delegate, repeated: %d writes, want 1", st.puts-puts)
	}
	for range 2 {
		must(t, m1InA.commit(b, 11, hostA, nodeA))
	}
	if st.puts != puts+2 {
		t.Fatalf("a cell's Commit, repeated: %d writes, want 1", st.puts-puts-1)
	}
	b = restarted(t, st, rec)
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	refused(t, "central's Commit after a restart", commit(b, "a12", 12, active, nodeB), eristatus.ReasonDelegatedToAnother, 0)
	expectRoutes(t, rec, m1InA.route(11, nodeA))
}

// TestASubjectWithoutARecordIsNotDelegated: once its FabricSubject is gone (an
// operator deleted it, or the state API lost it) every call of the cell is
// refused: it does not pass for a subject nobody ever held.
func TestASubjectWithoutARecordIsNotDelegated(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	must(t, st.Delete(context.Background(), stored(t, st)))
	b.resync(context.Background())
	for what, err := range map[string]error{
		"Commit": m1InA.commit(b, 11, hostA, nodeA), "Withdraw": m1InA.withdraw(b, 11), "Fence": m1InA.fence(b, 11, nodeA), "Unfence": m1InA.unfence(b),
	} {
		refused(t, what, err, eristatus.ReasonNotDelegated, 0)
	}
	expectRoutes(t, rec)
	if s := stored(t, st); s != nil {
		t.Fatalf("a refused call stored %+v", s)
	}
}

// TestACellsCommitIsHeldAgainstItsOwnHosts: the VTEP of a cell's Commit is an
// address of the host it names, as assessed for that cell; what another cell
// or central said of hosts changes nothing, and neither does their later
// list. No refused Commit stores or originates anything.
func TestACellsCommitIsHeldAgainstItsOwnHosts(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, m1InA.give(b))
	puts := st.puts
	for _, h := range []*corev1alpha1.HostIncarnation{nil, {Name: "a"}, {Uid: "uid-a"}} {
		refused(t, fmt.Sprintf("Commit for host {%v}", h), m1InA.commit(b, 11, h, nodeA), "", codes.InvalidArgument)
	}
	assess(t, b, targetOf(hostA, nodeA))
	assessFor(t, b, "cell-b", targetOf(hostA, nodeA), targetOf(hostB, nodeB))
	refused(t, "Commit on a host only others were asked about", m1InA.commit(b, 11, hostA, nodeA), "", codes.Unavailable)

	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	refused(t, "Commit on another cell's host", m1InA.commit(b, 11, hostB, nodeB), "", codes.Unavailable)
	refused(t, "Commit at another cell's VTEP", m1InA.commit(b, 11, hostA, nodeB), eristatus.ReasonConflict, 0)
	refused(t, "Commit on an earlier incarnation", m1InA.commit(b, 11, &corev1alpha1.HostIncarnation{Name: "a", Uid: "old"}, nodeA), eristatus.ReasonStaleHostIncarnation, 0)
	if st.puts != puts {
		t.Fatalf("%d writes for refused Commits", st.puts-puts)
	}
	expectRoutes(t, rec)

	assessFor(t, b, "cell-b", targetOf(hostB, nodeB))
	assess(t, b)
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	expectRoutes(t, rec, m1InA.route(11, nodeA))

	// After a restart nobody was asked yet: a Commit waits, and what ends an
	// epoch does not.
	b = restarted(t, st, rec)
	must(t, m1InA.fence(b, 11, nodeA))
	must(t, m1InA.withdraw(b, 11))
	refused(t, "Commit after a restart", m1InA.commit(b, 12, hostA, nodeA), "", codes.Unavailable)
}

// TestAnEpochMovesToAnotherHostOfTheCell: a cell recovers its Machine without
// central: the lost host's epoch is fenced with its address, the next one
// committed elsewhere, and the late Commit of the first stays refused, by
// another process too.
func TestAnEpochMovesToAnotherHostOfTheCell(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, m1InA.give(b))
	hosts := []*corev1alpha1.HostTarget{targetOf(hostA, nodeA), targetOf(hostB, nodeB)}
	assessFor(t, b, m1InA.cell, hosts...)
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	refused(t, "the next epoch before the Fence", m1InA.commit(b, 12, hostB, nodeB), eristatus.ReasonInUse, 0)
	expectRoutes(t, rec, m1InA.route(11, nodeA))
	other := bystander(t, b, nodeA)

	must(t, m1InA.fence(b, 11, nodeA))
	expectRoutes(t, rec)
	b = restarted(t, st, rec)
	assessFor(t, b, m1InA.cell, hosts...)
	must(t, m1InA.commit(b, 12, hostB, nodeB))
	refused(t, "the late Commit of the lost host", m1InA.commit(b, 11, hostA, nodeA), eristatus.ReasonFenced, 0)
	expectRoutes(t, rec, m1InA.route(12, nodeB))
	expectReason(t, assessFor(t, b, m1InA.cell, hosts...)[0], runtimev1alpha1.ReasonOutstandingHostFence)

	must(t, m1InA.unfence(b))
	expectRoutes(t, rec, m1InA.route(12, nodeB), other)
	must(t, m1InA.withdraw(b, 11))
	expectRoutes(t, rec, m1InA.route(12, nodeB), other)
}

// TestAFenceThatFencesNothingCutsNoHostOff: a Fence that is refused, or that is
// a cell's below its delegation, does nothing with the host's addresses.
func TestAFenceThatFencesNothingCutsNoHostOff(t *testing.T) {
	b, st, rec := newDelegating(t)
	other := bystander(t, b, nodeA)
	refused(t, "a cell's Fence without a delegation", m1InA.fence(b, 11, nodeA), eristatus.ReasonNotDelegated, 0)
	must(t, m1InA.give(b))
	puts := st.puts
	must(t, m1InA.fence(b, m1InA.base, nodeA))
	refused(t, "a cell's Fence up to the end", m1InA.fence(b, m1InA.end, nodeA), eristatus.ReasonDelegatedRangeExceeded, 0)
	cellB := m1InA
	cellB.cell = "cell-b"
	refused(t, "another cell's Fence", cellB.fence(b, 11, nodeA), eristatus.ReasonDelegatedToAnother, 0)
	refused(t, "central's Fence short of the end", lost(b, subj, 11, nodeA), eristatus.ReasonDelegatedRangeNotCovered, 0)
	if st.puts != puts {
		t.Fatalf("%d writes", st.puts-puts)
	}
	expectRoutes(t, rec, other)
	must(t, m1InA.fence(b, 11, nodeA))
	expectRoutes(t, rec)
}

// TestACellsUnfenceEndsItsOwnAddressFences: the address fence of a node that
// central's Fence set stands beside the cell's of the same node, and a cell's
// Unfence, with its Machine recovered, ends the cell's alone. Central's
// Unfence ends both.
func TestACellsUnfenceEndsItsOwnAddressFences(t *testing.T) {
	for name, before := range map[string]bool{"set before the delegation": true, "set beside it": false} {
		t.Run(name, func(t *testing.T) {
			b, _, rec := newDelegating(t)
			other := bystander(t, b, nodeA)
			if before {
				must(t, lost(b, subj, 5, nodeA))
			}
			must(t, m1InA.give(b))
			if !before {
				must(t, lost(b, subj, 5, nodeA))
			}
			assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA), targetOf(hostB, nodeB))
			must(t, m1InA.fence(b, 11, nodeA, "192.0.2.9"))
			must(t, m1InA.commit(b, 12, hostB, nodeB))
			must(t, m1InA.unfence(b))
			expectRoutes(t, rec, m1InA.route(12, nodeB)) // nodeA is cut off still
			expectReason(t, assess(t, b, targetOf(hostA, "192.0.2.9"))[0], "")

			_, err := b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
			must(t, err)
			expectRoutes(t, rec, m1InA.route(12, nodeB), other)
		})
	}
}

// TestACellsFenceIsAboutItsOwnEpochs: where central's attachments of the
// subject were, on another cell's hosts, neither counts as missed by a cell's
// Fence nor is named to it.
func TestACellsFenceIsAboutItsOwnEpochs(t *testing.T) {
	b, _, _ := newDelegating(t)
	must(t, commit(b, "a5", 5, active, nodeB))
	must(t, lost(b, subj, 5))
	must(t, m1InA.give(b))
	must(t, m1InA.fence(b, 11, nodeA)) // 11 was never committed
	assessFor(t, b, m1InA.cell, targetOf(hostB, "192.0.2.3"))
	must(t, m1InA.commit(b, 12, hostB, "192.0.2.3"))
	if err := m1InA.fence(b, 12, "192.0.2.9"); err == nil || !strings.Contains(err.Error(), "192.0.2.3") || strings.Contains(err.Error(), nodeB) {
		t.Fatalf("a cell's Fence that misses its host: %v, want its own VTEP named and no other", err)
	}
}

// TestCentralsReleaseCutsTheCellOff: central's release of a delegated range is
// a Fence of it: the cell's route goes before the answer, which waits for a
// reflector, and the cell's late calls are refused by a restarted backend too.
func TestCentralsReleaseCutsTheCellOff(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: m1InA.id(11), Subject: subj, Epoch: 11})
	refused(t, "central's plain Withdraw of the cell's", err, eristatus.ReasonDelegatedToAnother, 0)
	r := m1InA.route(11, nodeA)
	expectRoutes(t, rec, r)

	rec.stick(r.Key())
	for range 2 {
		refused(t, "the release while the speaker keeps the route", m1InA.release(b), "", codes.Unavailable)
	}
	rec.stick()
	rec.down = true
	refused(t, "the release without a reflector", m1InA.release(b), "", codes.Unavailable)
	expectRoutes(t, rec)
	rec.down = false
	must(t, m1InA.release(b))

	b = restarted(t, st, rec)
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	refused(t, "the cell's Commit after the end", m1InA.commit(b, 11, hostA, nodeA), eristatus.ReasonDelegationEnded, 0)
	refused(t, "the delegation again", m1InA.give(b), eristatus.ReasonDelegationEnded, 0)
	must(t, m1InA.withdraw(b, 11))
	expectRoutes(t, rec)

	bad := &networkruntimev1alpha1.WithdrawRequest{AttachmentId: m1InA.grant(), EndsDelegation: m1InA.ends()}
	if _, err := b.Withdraw(context.Background(), bad); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a release of a delegation without a subject: %v, want InvalidArgument: an OK says that it ended", err)
	}
}

// TestADelegatedSubjectIsNeverCollected: the record of a delegation, active or
// ended, stays when its Machine is gone and nothing holds it: it is what
// refuses the cell's late calls.
func TestADelegatedSubjectIsNeverCollected(t *testing.T) {
	for name, end := range map[string]bool{"active": false, "ended": true} {
		t.Run(name, func(t *testing.T) {
			st := NewMemoryStore()
			b, err := New(context.Background(), Config{Store: st, Originator: &recorder{}, Delegation: true,
				Machines: func(context.Context) (map[string]bool, error) { return map[string]bool{}, nil }})
			must(t, err)
			must(t, m1InA.give(b))
			assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
			must(t, m1InA.commit(b, 11, hostA, nodeA))
			must(t, m1InA.withdraw(b, 11))
			want := ""
			if end {
				must(t, m1InA.release(b))
				want = eristatus.ReasonDelegationEnded
			}
			b.collect(context.Background())
			if stored(t, st) == nil {
				t.Fatal("the subject was collected")
			}
			if err := m1InA.commit(b, 12, hostA, nodeA); eristatus.Reason(err) != want || want == "" && err != nil {
				t.Fatalf("the cell's next Commit: %v, want %q", err, want)
			}
		})
	}
}

// TestACellLearnsNothingOfOthers: no answer to a cell names another subject,
// its host, or an object of the provider's.
func TestACellLearnsNothingOfOthers(t *testing.T) {
	b, st, rec := newDelegating(t)
	must(t, commitOf(b, "secret", "s01", nodeB)) // with m1's MAC
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	check := func(what string, err error, reason string, code codes.Code) {
		t.Helper()
		refused(t, what, err, reason, code)
		for _, secret := range []string{"secret", nodeB, "fs-", "02:ec:00:00:00:0f"} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("%s: %q names %s", what, err, secret)
			}
		}
	}
	err := m1InA.commit(b, 11, hostA, nodeA)
	check("Commit of a MAC in use", err, eristatus.ReasonConflict, 0)
	if !strings.Contains(err.Error(), MACInUse) {
		t.Errorf("%v does not say %s", err, MACInUse)
	}
	must(t, withdrawOf(b, "secret", "s01"))
	must(t, m1InA.commit(b, 11, hostA, nodeA))

	// The address fence takes another Machine's route with it, which the
	// speaker keeps.
	other := bystander(t, b, nodeA)
	rec.stick(other.Key())
	check("Fence while the speaker keeps another's route", m1InA.fence(b, 11, nodeA), "", codes.Unavailable)
	rec.stick()
	must(t, m1InA.fence(b, 11, nodeA))

	// The host shows that it lives, and another subject's fence of it cannot be
	// ended.
	must(t, lost(b, &corev1alpha1.NetworkSubject{MachineId: "secret", Interface: "eth0"}, 1, nodeA))
	st.failOf = "secret/eth0"
	check("Commit whose host has another's address fence", m1InA.commit(b, 12, hostA, nodeA), "", codes.Unavailable)
	st.failOf = ""
	must(t, m1InA.commit(b, 12, hostA, nodeA))
	expectRoutes(t, rec, m1InA.route(12, nodeA), other)

	b.unreadable = []string{"fs-0123"}
	r := assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))[0]
	if r.GetFenceIntegrityHealthy() || len(r.GetIncidents()) != 1 || strings.Contains(r.String(), "fs-") {
		t.Fatalf("a cell is told %v, want an incident that names no object", r)
	}
}

// TestALateCallAtTheLastLeader: the old leader, which still believes that it
// leads, stores nothing for the cell once there is a new one, whether central
// has ended the delegation there or not, and answers no OK.
func TestALateCallAtTheLastLeader(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	leader := func(token int64) *Backend {
		return restarted(t, &CRDStore{Client: c, Namespace: ns, LeaderToken: token}, &recorder{})
	}
	old := leader(1)
	must(t, m1InA.give(old))
	assessFor(t, old, m1InA.cell, targetOf(hostA, nodeA))
	older := leader(1)
	assessFor(t, older, m1InA.cell, targetOf(hostA, nodeA))
	next := leader(2)
	refused(t, "the old leader's Commit", m1InA.commit(old, 11, hostA, nodeA), "", codes.Unavailable)
	must(t, lost(next, subj, m1InA.end))
	refused(t, "the old leader's Commit after the end", m1InA.commit(older, 11, hostA, nodeA), eristatus.ReasonDelegationEnded, 0)
	refused(t, "the old leader's Commit again", m1InA.commit(old, 11, hostA, nodeA), "", codes.Unavailable)
	assessFor(t, next, m1InA.cell, targetOf(hostA, nodeA))
	refused(t, "the cell's Commit at the new leader", m1InA.commit(next, 11, hostA, nodeA), eristatus.ReasonDelegationEnded, 0)
}

// TestWhatACellLeavesIsDropped: the released attachments and the tombstones a
// cell leaves go with its later epochs, so the subject stays small; the
// record alone refuses what they refused.
func TestWhatACellLeavesIsDropped(t *testing.T) {
	b, st, rec := newDelegating(t)
	long := m1InA
	long.end = 1000
	must(t, long.give(b))
	assessFor(t, b, long.cell, targetOf(hostA, nodeA))
	for e := int64(11); e < 200; e++ {
		must(t, long.commit(b, e, hostA, nodeA))
		must(t, long.fence(b, e))
		must(t, long.withdraw(b, e))
	}
	must(t, long.withdraw(b, 300)) // never committed: only the tombstone refuses it
	if s := stored(t, st); len(s.Attachments) > 1 || !slices.Equal(s.Tracker.ReleasedIDs, []string{long.id(300)}) || s.size() > 2000 {
		t.Fatalf("%d attachments, tombstones %v, %d bytes after 189 epochs", len(s.Attachments), s.Tracker.ReleasedIDs, s.size())
	}
	refused(t, "a dropped epoch", long.commit(b, 150, hostA, nodeA), eristatus.ReasonFenced, 0)
	refused(t, "an epoch released first", long.commit(b, 300, hostA, nodeA), eristatus.ReasonConflict, 0)
	expectRoutes(t, rec)
}

// TestARepeatedWithdrawLooksForTheRoute: an attachment is dropped only once
// the speaker let go of its route, whatever other call comes between: until
// then its Withdraw is not OK.
func TestARepeatedWithdrawLooksForTheRoute(t *testing.T) {
	b, _, rec := newDelegating(t)
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	r := m1InA.route(11, nodeA)
	rec.stick(r.Key())
	refused(t, "Withdraw while the speaker keeps the route", m1InA.withdraw(b, 11), "", codes.Unavailable)
	_ = m1InA.withdraw(b, 15)
	refused(t, "Withdraw again", m1InA.withdraw(b, 11), "", codes.Unavailable)
	rec.stick()
	must(t, m1InA.withdraw(b, 11))
	expectRoutes(t, rec)
}

// TestCentralCanFenceWhateverACellSent: a cell fills its subject until it is
// refused, with Commits, Fences of many addresses and Withdraws of epochs it
// never committed. What it committed it can still end, and central's Fence, its
// Unfence and its release are written all the same.
func TestCentralCanFenceWhateverACellSent(t *testing.T) {
	c, _ := kubetest.Start(t)
	st := &CRDStore{Client: c, Namespace: kubetest.Namespace(t, c)}
	b := restarted(t, st, &recorder{})
	long := m1InA
	long.end = 1 << 31
	must(t, long.give(b))
	assessFor(t, b, long.cell, targetOf(hostA, nodeA))
	refusedFull := func(what string, err error) {
		t.Helper()
		refused(t, what, err, "", codes.ResourceExhausted)
	}
	// fill puts into the subject what as many calls would, until it is nearly
	// as large as limit.
	fill := func(limit int, add func(s *Subject, i int)) {
		t.Helper()
		b.mu.Lock()
		defer b.mu.Unlock()
		next := b.x.subjects["m1/eth0"].clone()
		for i := 0; next.size() < limit-8_000; {
			for range 20 {
				add(next, i)
				i++
			}
		}
		_, err := b.store(context.Background(), next)
		must(t, err)
	}

	// Attachments that are fenced and never withdrawn.
	fill(maxCellCommit, func(s *Subject, i int) {
		e := long.base + 1 + int64(i)
		s.Attachments[long.id(e)] = evpnv1alpha1.FabricAttachment{ID: long.id(e), Epoch: e, Node: nodeA, MAC: mac, IP: "10.10.0.2", VNI: 10001, Context: gctx, Fenced: true}
		if s.Tracker.Holders == nil {
			s.Tracker.Holders = map[string]subject.HolderState{}
		}
		s.Tracker.Holders[long.id(e)] = subject.HolderState{Epoch: e, Mode: subject.Active}
		s.Tracker.Active, s.Tracker.ActiveID, s.Tracker.FencedUpTo = e, long.id(e), e
	})
	n := stored(t, st).Tracker.Active
	for {
		if err := long.commit(b, n+1, hostA, nodeA); err != nil {
			refusedFull("Commit", err)
			break
		}
		n++
		must(t, long.fence(b, n))
	}
	must(t, long.withdraw(b, n))

	// Address fences, then tombstones.
	since := metav1.NewTime(time.Now().Truncate(time.Second))
	fill(maxCellEnd, func(s *Subject, i int) {
		if s.AddressFences == nil {
			s.AddressFences = map[fenceKey]evpnv1alpha1.FabricAddressFence{}
		}
		f := evpnv1alpha1.FabricAddressFence{Node: fmt.Sprintf("2001:db8:ffff:ffff:ffff:ffff:%x:%x", 0x1000+i>>12, 0x1000+i&0xfff), BaseEpoch: long.base, UpTo: n, Since: since, Unfenced: true}
		s.AddressFences[keyOfFence(f)] = f
	})
	many := func(net, count int) (addrs []string) {
		for i := range count {
			addrs = append(addrs, fmt.Sprintf("2001:db8:eeee:eeee:eeee:eeee:%x:%x", 0x1000+net, 0x1000+i))
		}
		return addrs
	}
	refused(t, "a cell's Fence with too many addresses", long.fence(b, n, many(0, maxFenceAddresses+1)...), "", codes.InvalidArgument)
	for i := 0; ; i++ {
		if err := long.fence(b, n, append(many(i, maxFenceAddresses-1), nodeA)...); err != nil {
			refusedFull("a cell's Fence with addresses", err)
			break
		}
	}
	for i := int64(0); ; i++ {
		if err := long.withdraw(b, n+1000+i); err != nil {
			refusedFull("a cell's Withdraw of an epoch it never committed", err)
			break
		}
	}
	must(t, long.fence(b, n+1)) // without addresses it always ends an epoch

	// Central's: one below the delegation, which leaves all that is there, and
	// its Unfence; then the one that ends the delegation.
	must(t, lost(b, subj, 5, many(0xf00, maxFenceAddresses)...))
	_, err := b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
	must(t, err)
	obj := &evpnv1alpha1.FabricSubject{}
	must(t, c.Get(context.Background(), client.ObjectKey{Namespace: st.Namespace, Name: ObjectName("m1/eth0")}, obj))
	raw, err := json.Marshal(obj)
	must(t, err)
	t.Logf("the subject at its largest: %d bytes in the API server, %d of them the spec", len(raw), stored(t, st).size())
	must(t, long.release(b))
	refused(t, "the cell's Commit", long.commit(b, n+2, hostA, nodeA), eristatus.ReasonDelegationEnded, 0)
	must(t, commit(b, "central", long.end+1, active, nodeB))
	must(t, commit(b, "central2", long.end+2, active, nodeB))
	if s := stored(t, st); len(s.Attachments) > 2 || len(s.Tracker.Holders) > 2 || len(s.Tracker.ReleasedIDs) > 2 {
		t.Fatalf("after the end the subject still has %d attachments, %d holders and %d tombstones", len(s.Attachments), len(s.Tracker.Holders), len(s.Tracker.ReleasedIDs))
	}
}

// TestCentralsFenceTakesTheVTEPOfManyAddresses: central's Fence is never
// refused for its number of addresses. It cuts off the VTEP the subject was on
// before any other, and says so when nothing tells which it is.
func TestCentralsFenceTakesTheVTEPOfManyAddresses(t *testing.T) {
	b, st, rec := newDelegating(t)
	const vtep = "198.51.100.9"
	addrs := []string{vtep}
	for i := range 2 * maxFenceAddresses {
		addrs = append(addrs, fmt.Sprintf("10.0.0.%d", i))
	}
	must(t, commit(b, "a1", 1, active, vtep))
	must(t, lost(b, subj, 1, addrs...))
	expectRoutes(t, rec)
	s := stored(t, st)
	if _, ok := s.fencedAt(vtep); !ok || len(s.AddressFences) != maxFenceAddresses {
		t.Fatalf("%d address fences, its VTEP's %v; want %d with it", len(s.AddressFences), ok, maxFenceAddresses)
	}
	if why := notCutOff(t, b, &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}, 1, addrs...); !strings.Contains(why, "129 addresses") {
		t.Fatalf("a Fence that may miss the VTEP says %q", why)
	}
}
