// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// recorder is an Originator that holds what it was given, as a speaker
// does, but for the keys in stuck: a route of such a key stays as it was
// (a refused add or withdrawal), and Sync reports it.
type recorder struct {
	mu   sync.Mutex
	held map[string]routes.Route
	// down: no route reflector is connected.
	down bool
	// others are the routes the reflectors have from other originators; unknown,
	// if set, is why they cannot say.
	others  []routes.Route
	unknown error
	stuck   map[string]bool
}

func (r *recorder) Sync(_ context.Context, desired []routes.Route) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.apply(map[string]routes.Route{}, desired)
}

func (r *recorder) Update(_ context.Context, desired []routes.Route, withdraw []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := maps.Clone(r.held)
	if next == nil {
		next = map[string]routes.Route{}
	}
	for _, k := range withdraw {
		delete(next, k)
	}
	return r.apply(next, desired)
}

func (r *recorder) Connected(context.Context) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.down, nil
}

func (r *recorder) FromOthers(context.Context) ([]routes.Route, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return nil, speaker.ErrNoReflector
	}
	return r.others, r.unknown
}

func (r *recorder) Holds(key string) (routes.Route, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	x, ok := r.held[key]
	return x, ok
}

// apply holds next with desired, but for the stuck keys. Called with mu
// held.
func (r *recorder) apply(next map[string]routes.Route, desired []routes.Route) error {
	for _, d := range desired {
		next[d.Key()] = d
	}
	var errs []error
	for k := range r.stuck {
		old, had := r.held[k]
		d, want := next[k]
		if had != want || old != d {
			errs = append(errs, fmt.Errorf("%s is stuck", k))
		}
		if had {
			next[k] = old
		} else {
			delete(next, k)
		}
	}
	r.held = next
	return errors.Join(errs...)
}

func (r *recorder) Announced() []routes.Route {
	r.mu.Lock()
	defer r.mu.Unlock()
	return routes.Sorted(slices.Collect(maps.Values(r.held)))
}

// stick makes the routes of key stay as they are (nil: none).
func (r *recorder) stick(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stuck = map[string]bool{}
	for _, k := range keys {
		r.stuck[k] = true
	}
}

func (r *recorder) routes() []routes.Route { return r.Announced() }

// countingStore counts Puts and Claims, and fails those of the subject failOf.
type countingStore struct {
	*MemoryStore
	failOf string
	puts   int
	claims atomic.Int32
}

func (c *countingStore) Claim(ctx context.Context) ([]*Subject, error) {
	c.claims.Add(1)
	return c.MemoryStore.Claim(ctx)
}

func (c *countingStore) Put(ctx context.Context, s *Subject) (*Subject, error) {
	c.puts++
	if c.failOf != "" && s.Key() == c.failOf {
		return nil, fmt.Errorf("FabricSubject %s of %s: timeout", ObjectName(s.Key()), s.Key())
	}
	return c.MemoryStore.Put(ctx, s)
}

const (
	nodeA = "192.0.2.1"
	nodeB = "192.0.2.2"
	mac   = "02:ec:00:00:00:01"
)

var (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	subj   = &corev1alpha1.NetworkSubject{MachineId: "m1", Interface: "eth0"}
	gctx   = gctxOf(mac)
)

// gctxOf is the grant context of an interface with mac.
func gctxOf(mac string) []byte {
	return evpncontext.Context{VNI: 10001, MAC: mac, IP: "10.10.0.2", PrefixLen: 24, MTU: 1450}.Encode()
}

// bindingOf is the binding the agent on node answers for an interface with
// mac.
func bindingOf(node, mac string) []byte {
	return evpncontext.Binding{VTEP: netip.MustParseAddr(node), MAC: mac}.Encode()
}

func newBackend(t *testing.T) (*Backend, *countingStore, *recorder) {
	t.Helper()
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	b, err := New(context.Background(), Config{Store: st, Originator: rec})
	if err != nil {
		t.Fatal(err)
	}
	return b, st, rec
}

// commit is m1InA's, on the host at node. given comes before it.
func commit(b *Backend, epoch int64, mode corev1alpha1.GrantMode, node string) error {
	if mode == target {
		return m1InA.commitTarget(b, epoch, hostAt(node), node)
	}
	return m1InA.commit(b, epoch, hostAt(node), node)
}

func route(node string, epoch, pref uint32) routes.Route {
	return routes.Route{Kind: routes.MACIP, VNI: 10001, Node: node, MAC: mac, IP: "10.10.0.2", LocalPref: pref, Epoch: epoch}
}

func expectRoutes(t *testing.T, rec *recorder, macip ...routes.Route) {
	t.Helper()
	if want := routes.Fabric(macip); !slices.Equal(rec.routes(), want) {
		t.Fatalf("originated:\n %+v\nwant:\n %+v", rec.routes(), want)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestCommitOriginatesAndIsIdempotent(t *testing.T) {
	b, st, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))
	puts := st.puts
	must(t, commit(b, 11, active, nodeA))
	if st.puts != puts {
		t.Fatalf("a repeated Commit stored the subject again (%d puts, then %d)", puts, st.puts)
	}
	err := commit(b, 11, active, nodeB)
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Commit from another node: %v, want CONFLICT", err)
	}
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))
}

func TestMigrationTargetThenPromote(t *testing.T) {
	b, _, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, commit(b, 12, target, nodeB))
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive), route(nodeB, 12, routes.PrefTarget))
	must(t, m1InA.promote(b, 12))
	expectRoutes(t, rec, route(nodeB, 12, routes.PrefActive))
	// The superseded source is STALE_EPOCH; the promoted target re-commits
	// in either mode.
	if err := commit(b, 11, active, nodeA); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("the source's Commit after Promote: %v, want STALE_EPOCH", err)
	}
	must(t, commit(b, 12, active, nodeB))
	must(t, commit(b, 12, target, nodeB))
}

func TestRollbackWithdrawsTheTarget(t *testing.T) {
	b, _, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, commit(b, 12, target, nodeB))
	must(t, m1InA.withdraw(b, 12))
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))
	if err := commit(b, 12, target, nodeB); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("a withdrawn target's Commit: %v, want CONFLICT (tombstone)", err)
	}
}

func TestFenceWithdrawsAndRefuses(t *testing.T) {
	b, _, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, m1InA.fence(b, 11))
	expectRoutes(t, rec)
	if err := commit(b, 11, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced {
		t.Fatalf("Commit at a fenced epoch: %v, want FENCED", err)
	}
	must(t, commit(b, 13, active, nodeB))
	expectRoutes(t, rec, route(nodeB, 13, routes.PrefActive))
}

func TestStoreFailureChangesNothing(t *testing.T) {
	b, st, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	st.Fail = errors.New("apiserver down")
	err := commit(b, 12, target, nodeB)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit while the store fails: %v, want Unavailable", err)
	}
	st.Fail = nil
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))
	must(t, commit(b, 12, target, nodeB))
}

func TestWithdrawOfAnUnknownSubjectStoresNothing(t *testing.T) {
	b, st, _ := newBackend(t)
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "x", Subject: subj, Epoch: 1})
	must(t, err)
	_, err = b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "x"})
	must(t, err)
	if st.puts != 0 {
		t.Fatalf("%d puts, want none", st.puts)
	}
}

// TestRestartReoriginates: a new backend on the same store originates the
// same routes before it serves.
func TestRestartReoriginates(t *testing.T) {
	b, st, _ := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	must(t, commit(b, 12, target, nodeB))
	rec := &recorder{}
	b2 := restarted(t, st, rec)
	knowsHosts(t, b2, m1InA.cell)
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive), route(nodeB, 12, routes.PrefTarget))
	if err := commit(b2, 11, active, nodeB); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("after the restart a changed Commit: %v, want CONFLICT", err)
	}
}

// TestCommitValidates: a Commit the backend cannot take, a binding that does
// not decode or has another MAC than the grant among them, is refused for
// good, stores nothing and originates no route.
func TestCommitValidates(t *testing.T) {
	b, st, rec := newBackend(t)
	given(t, b, m1InA)
	puts := st.puts
	id, own := m1InA.id(11), m1InA.ref()
	for name, req := range map[string]*networkruntimev1alpha1.CommitRequest{
		"no subject":  {AttachmentId: id, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx, Binding: bindingOf(nodeA, mac)},
		"no id":       {Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx, Binding: bindingOf(nodeA, mac)},
		"ipv6 node":   {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx, Binding: bindingOf("fd00::1", mac)},
		"bad mac":     {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx, Binding: bindingOf(nodeA, "x")},
		"another mac": {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx, Binding: bindingOf(nodeA, "02:ec:00:00:00:99")},
		"no binding":  {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx},
		"no evpn one": {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: gctx, Binding: []byte("\x00\xff")},
		"bad context": {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Mode: active, Context: []byte("{}"), Binding: bindingOf(nodeA, mac)},
		"no mode":     {AttachmentId: id, Subject: subj, Epoch: 11, Host: hostA, Delegation: own, Context: gctx, Binding: bindingOf(nodeA, mac)},
	} {
		if _, err := b.Commit(context.Background(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", name, err)
		}
	}
	// An epoch that no route can carry is in no range.
	high := delegated{subject: subjectOf("m2"), mac: mac, base: 1 << 32, end: 1 << 33, assignment: "a-m2", cell: m1InA.cell}
	refused(t, "a range above 2^32", high.give(b), "", codes.InvalidArgument)
	if st.puts != puts {
		t.Errorf("%d writes for refused calls", st.puts-puts)
	}
	expectRoutes(t, rec)
}

// TestARetriedVerbChecksTheSpeaker: a verb whose routes the speaker could
// not take is Unavailable, and stays so when retried, although the stored
// state does not change any more, until the speaker holds them: a Fence is
// never reported done while its route is still announced.
func TestARetriedVerbChecksTheSpeaker(t *testing.T) {
	b, _, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	r := route(nodeA, 11, routes.PrefActive)
	fence := func() error { return m1InA.fence(b, 11) }
	rec.stick(r.Key())
	for i := range 2 {
		if err := fence(); status.Code(err) != codes.Unavailable {
			t.Fatalf("Fence #%d while the speaker keeps the route: %v, want Unavailable", i+1, err)
		}
	}
	rec.stick()
	must(t, fence())
	expectRoutes(t, rec)

	r3 := route(nodeB, 13, routes.PrefActive)
	rec.stick(r3.Key())
	for i := range 2 {
		if err := commit(b, 13, active, nodeB); status.Code(err) != codes.Unavailable {
			t.Fatalf("Commit #%d while the speaker refuses the route: %v, want Unavailable", i+1, err)
		}
	}
	rec.stick()
	must(t, commit(b, 13, active, nodeB))
	expectRoutes(t, rec, r3)
}

// TestAnAmbiguousPutIsReadBack: a store write that took effect although
// the backend got an error (a timeout after the commit) is read back: the
// Fence it stored withdraws the route at once, and later verbs are not
// refused as conflicts with the backend's own write.
func TestAnAmbiguousPutIsReadBack(t *testing.T) {
	b, st, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	st.Lose = errors.New("timeout")
	err := m1InA.fence(b, 11)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Fence whose write was lost: %v, want Unavailable", err)
	}
	st.Lose = nil
	expectRoutes(t, rec)
	must(t, m1InA.fence(b, 11))
	must(t, commit(b, 13, active, nodeB))
	expectRoutes(t, rec, route(nodeB, 13, routes.PrefActive))

	// A Delegate (a create) and a first Commit whose writes were lost.
	m2 := runs("m2", "02")
	for _, call := range []func() error{
		func() error { return m2.give(b) },
		func() error { return m2.commit(b, 11, hostA, nodeA) },
	} {
		st.Lose = errors.New("timeout")
		if err := call(); status.Code(err) != codes.Unavailable {
			t.Fatalf("a call whose write was lost: %v, want Unavailable", err)
		}
		st.Lose = nil
		must(t, call())
	}
}

// TestAnotherWriterIsReadAndTheVerbReapplied: a write by someone else (the
// previous leader's last one) makes the backend's copy stale; its next
// write of the subject conflicts, and the verb is applied once more, to
// the subject read again.
func TestAnotherWriterIsReadAndTheVerbReapplied(t *testing.T) {
	b, st, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	other := restarted(t, st, &recorder{})
	knowsHosts(t, other, m1InA.cell)
	must(t, commit(other, 12, target, nodeB))
	must(t, m1InA.withdraw(b, 11))
	expectRoutes(t, rec, route(nodeB, 12, routes.PrefTarget))
	must(t, m1InA.promote(b, 12))
	expectRoutes(t, rec, route(nodeB, 12, routes.PrefActive))
}

// TestNoVerbWhileNotLeading (re-review I1): a backend whose process may no
// longer lead (Config.Leading fails: a pause past the lease's renewal)
// refuses every verb before it writes, and its Run's resync ticks neither
// claim nor read the subjects again, nor originate anything new.
func TestNoVerbWhileNotLeading(t *testing.T) {
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	var leading atomic.Bool
	var asked atomic.Int32
	leading.Store(true)
	b, err := New(context.Background(), Config{Store: st, Originator: rec, ResyncInterval: 10 * time.Millisecond, Leading: func() error {
		asked.Add(1)
		if !leading.Load() {
			return errors.New("the lease was last renewed 12s ago")
		}
		return nil
	}})
	must(t, err)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	leading.Store(false)
	puts := st.puts
	if err := commit(b, 12, target, nodeB); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit while not leading: %v, want Unavailable", err)
	}
	if err := m1InA.fence(b, 11); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fence while not leading: %v, want Unavailable", err)
	}
	if st.puts != puts {
		t.Fatalf("%d writes while not leading", st.puts-puts)
	}
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))

	// Another writer's subject in the store, which a resync would adopt.
	writer, m2 := restarted(t, st.MemoryStore, &recorder{}), runs("m2", "02")
	given(t, writer, m2)
	must(t, m2.commit(writer, 11, hostB, nodeB))
	claims := st.claims.Load()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	// At least five ticks, each asking Leading.
	from := asked.Load()
	for deadline := time.Now().Add(5 * time.Second); asked.Load() < from+5 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
	}
	cancel()
	<-done
	if n := st.claims.Load() - claims; n > 0 {
		t.Errorf("Run claimed the subjects %d times while not leading", n)
	}
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))
}

// TestCommitRefusesAMACAnotherSubjectUses (re-review m1): two subjects'
// live attachments never share a MAC on one VNI (their routes would
// compete as one host's moves); the second Commit is CONFLICT. Another
// VNI, or once the first is withdrawn, it is free.
func TestCommitRefusesAMACAnotherSubjectUses(t *testing.T) {
	b, _, rec := newBackend(t)
	given(t, b, m1InA)
	must(t, commit(b, 11, active, nodeA))
	m2, m3 := runs("m2", "01"), runs("m3", "01")
	m3.vni = 10002
	given(t, b, m2, m3)
	if err := m2.commit(b, 11, hostB, nodeB); eristatus.Reason(err) != eristatus.ReasonConflict || !strings.HasPrefix(status.Convert(err).Message(), MACInUse+": ") {
		t.Fatalf("Commit of a MAC another subject uses on the VNI: %v, want CONFLICT with a message starting %q (core shows it as BindingConflict)", err, MACInUse+": ")
	}
	expectRoutes(t, rec, route(nodeA, 11, routes.PrefActive))
	must(t, m3.commit(b, 11, hostB, nodeB))
	must(t, m1InA.withdraw(b, 11))
	if err := m2.commit(b, 11, hostB, nodeB); err != nil {
		t.Fatalf("Commit of the MAC once the other subject's attachment was withdrawn: %v", err)
	}
}
