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

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// recorder is an Originator that holds what it was given, as a speaker
// does, but for the keys in stuck: a route of such a key stays as it was
// (a refused add or withdrawal), and Sync reports it.
type recorder struct {
	mu   sync.Mutex
	held map[string]routes.Route
	// down: no route reflector is connected.
	down  bool
	stuck map[string]bool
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

func commit(b *Backend, id string, epoch int64, mode corev1alpha1.GrantMode, node string) error {
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode, Context: gctx, Binding: bindingOf(node, mac),
	})
	return err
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
	must(t, commit(b, "a1", 1, active, nodeA))
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
	puts := st.puts
	must(t, commit(b, "a1", 1, active, nodeA))
	if st.puts != puts {
		t.Fatalf("a repeated Commit stored the subject again (%d puts, then %d)", puts, st.puts)
	}
	err := commit(b, "a1", 1, active, nodeB)
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Commit from another node: %v, want CONFLICT", err)
	}
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
}

func TestMigrationTargetThenPromote(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, commit(b, "a2", 2, target, nodeB))
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive), route(nodeB, 2, routes.PrefTarget))
	_, err := b.Promote(context.Background(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: "a2", Subject: subj, Epoch: 2})
	must(t, err)
	expectRoutes(t, rec, route(nodeB, 2, routes.PrefActive))
	// The superseded source is STALE_EPOCH; the promoted target re-commits
	// in either mode.
	if err := commit(b, "a1", 1, active, nodeA); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("the source's Commit after Promote: %v, want STALE_EPOCH", err)
	}
	must(t, commit(b, "a2", 2, active, nodeB))
	must(t, commit(b, "a2", 2, target, nodeB))
}

func TestRollbackWithdrawsTheTarget(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, commit(b, "a2", 2, target, nodeB))
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "a2", Subject: subj, Epoch: 2})
	must(t, err)
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
	if err := commit(b, "a2", 2, target, nodeB); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("a withdrawn target's Commit: %v, want CONFLICT (tombstone)", err)
	}
}

func TestFenceWithdrawsAndRefuses(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	must(t, err)
	expectRoutes(t, rec)
	if err := commit(b, "a1", 1, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced {
		t.Fatalf("Commit at a fenced epoch: %v, want FENCED", err)
	}
	must(t, commit(b, "a3", 3, active, nodeB))
	expectRoutes(t, rec, route(nodeB, 3, routes.PrefActive))
}

// TestFenceByHostAddress: a Fence with host_addresses suppresses every
// attachment on that node, other subjects' too, for good.
func TestFenceByHostAddress(t *testing.T) {
	b, _, rec := newBackend(t)
	other := &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	otherCtx := evpncontext.Context{VNI: 10001, MAC: "02:ec:00:00:00:02", IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}.Encode()
	commitOther := func(id string, epoch int64, node string) error {
		_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: id, Subject: other, Epoch: epoch, Mode: active, Context: otherCtx, Binding: bindingOf(node, "02:ec:00:00:00:02"),
		})
		return err
	}
	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, commitOther("o1", 1, nodeA))
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{nodeA}})
	must(t, err)
	expectRoutes(t, rec)
	// Accepted and held: not originated while the node is cut off.
	must(t, commitOther("o1", 1, nodeA))
	expectRoutes(t, rec)
	must(t, commitOther("o2", 2, nodeB))
	_, err = b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
	must(t, err)
	// o1 is superseded by o2 whatever the suppression.
	if err := commitOther("o1", 1, nodeA); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("the superseded attachment's Commit after the Unfence: %v, want STALE_EPOCH", err)
	}
}

func TestStoreFailureChangesNothing(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	st.Fail = errors.New("apiserver down")
	err := commit(b, "a2", 2, target, nodeB)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit while the store fails: %v, want Unavailable", err)
	}
	st.Fail = nil
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
	must(t, commit(b, "a2", 2, target, nodeB))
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
	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, commit(b, "a2", 2, target, nodeB))
	rec := &recorder{}
	b2, err := New(context.Background(), Config{Store: st, Originator: rec})
	must(t, err)
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive), route(nodeB, 2, routes.PrefTarget))
	if err := commit(b2, "a1", 1, active, nodeB); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("after the restart a changed Commit: %v, want CONFLICT", err)
	}
}

// TestCommitValidates: a Commit the backend cannot take, a binding that does
// not decode or has another MAC than the grant among them, is refused for
// good, stores nothing and originates no route.
func TestCommitValidates(t *testing.T) {
	b, st, rec := newBackend(t)
	for name, req := range map[string]*networkruntimev1alpha1.CommitRequest{
		"no subject":   {AttachmentId: "a", Epoch: 1, Mode: active, Context: gctx, Binding: bindingOf(nodeA, mac)},
		"no id":        {Subject: subj, Epoch: 1, Mode: active, Context: gctx, Binding: bindingOf(nodeA, mac)},
		"ipv6 node":    {AttachmentId: "a", Subject: subj, Epoch: 1, Mode: active, Context: gctx, Binding: bindingOf("fd00::1", mac)},
		"bad mac":      {AttachmentId: "a", Subject: subj, Epoch: 1, Mode: active, Context: gctx, Binding: bindingOf(nodeA, "x")},
		"another mac":  {AttachmentId: "a", Subject: subj, Epoch: 1, Mode: active, Context: gctx, Binding: bindingOf(nodeA, "02:ec:00:00:00:99")},
		"no binding":   {AttachmentId: "a", Subject: subj, Epoch: 1, Mode: active, Context: gctx},
		"no evpn one":  {AttachmentId: "a", Subject: subj, Epoch: 1, Mode: active, Context: gctx, Binding: []byte("\x00\xff")},
		"bad context":  {AttachmentId: "a", Subject: subj, Epoch: 1, Mode: active, Context: []byte("{}"), Binding: bindingOf(nodeA, mac)},
		"no mode":      {AttachmentId: "a", Subject: subj, Epoch: 1, Context: gctx, Binding: bindingOf(nodeA, mac)},
		"epoch > 2^32": {AttachmentId: "a", Subject: subj, Epoch: 1 << 33, Mode: active, Context: gctx, Binding: bindingOf(nodeA, mac)},
	} {
		if _, err := b.Commit(context.Background(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", name, err)
		}
	}
	if st.puts != 0 {
		t.Errorf("%d writes for refused Commits", st.puts)
	}
	expectRoutes(t, rec)
}

// TestARetriedVerbChecksTheSpeaker: a verb whose routes the speaker could
// not take is Unavailable, and stays so when retried, although the stored
// state does not change any more, until the speaker holds them: a Fence is
// never reported done while its route is still announced.
func TestARetriedVerbChecksTheSpeaker(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	r := route(nodeA, 1, routes.PrefActive)
	fence := func() error {
		_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
		return err
	}
	rec.stick(r.Key())
	for i := range 2 {
		if err := fence(); status.Code(err) != codes.Unavailable {
			t.Fatalf("Fence #%d while the speaker keeps the route: %v, want Unavailable", i+1, err)
		}
	}
	rec.stick()
	must(t, fence())
	expectRoutes(t, rec)

	r3 := route(nodeB, 3, routes.PrefActive)
	rec.stick(r3.Key())
	for i := range 2 {
		if err := commit(b, "a3", 3, active, nodeB); status.Code(err) != codes.Unavailable {
			t.Fatalf("Commit #%d while the speaker refuses the route: %v, want Unavailable", i+1, err)
		}
	}
	rec.stick()
	must(t, commit(b, "a3", 3, active, nodeB))
	expectRoutes(t, rec, r3)
}

// TestAnAmbiguousPutIsReadBack: a store write that took effect although
// the backend got an error (a timeout after the commit) is read back: the
// Fence it stored withdraws the route at once, and later verbs are not
// refused as conflicts with the backend's own write.
func TestAnAmbiguousPutIsReadBack(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	st.Lose = errors.New("timeout")
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Fence whose write was lost: %v, want Unavailable", err)
	}
	st.Lose = nil
	expectRoutes(t, rec)
	_, err = b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	must(t, err)
	must(t, commit(b, "a3", 3, active, nodeB))
	expectRoutes(t, rec, route(nodeB, 3, routes.PrefActive))

	// A first Commit (a create) whose write was lost.
	st.Lose = errors.New("timeout")
	other := &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	otherCtx := evpncontext.Context{VNI: 10001, MAC: "02:ec:00:00:00:02", IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}.Encode()
	otherReq := &networkruntimev1alpha1.CommitRequest{AttachmentId: "o1", Subject: other, Epoch: 1, Mode: active, Context: otherCtx, Binding: bindingOf(nodeA, "02:ec:00:00:00:02")}
	if _, err := b.Commit(context.Background(), otherReq); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit whose write was lost: %v, want Unavailable", err)
	}
	st.Lose = nil
	_, err = b.Commit(context.Background(), otherReq)
	must(t, err)
}

// TestAnotherWriterIsReadAndTheVerbReapplied: a write by someone else (the
// previous leader's last one) makes the backend's copy stale; its next
// write of the subject conflicts, and the verb is applied once more, to
// the subject read again.
func TestAnotherWriterIsReadAndTheVerbReapplied(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	other, err := New(context.Background(), Config{Store: st, Originator: &recorder{}})
	must(t, err)
	must(t, commit(other, "a2", 2, target, nodeB))
	_, err = b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "a1", Subject: subj, Epoch: 1})
	must(t, err)
	expectRoutes(t, rec, route(nodeB, 2, routes.PrefTarget))
	_, err = b.Promote(context.Background(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: "a2", Subject: subj, Epoch: 2})
	must(t, err)
	expectRoutes(t, rec, route(nodeB, 2, routes.PrefActive))
}

// TestUnfenceNeverBringsAFencedHolderBack: Unfence lifts the watermark for
// new holders only: the holders a Fence revoked stay withdrawn, and their
// Commit stays FENCED.
func TestUnfenceNeverBringsAFencedHolderBack(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	must(t, err)
	_, err = b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
	must(t, err)
	expectRoutes(t, rec)
	if err := commit(b, "a1", 1, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced {
		t.Fatalf("the fenced holder's Commit after Unfence: %v, want FENCED", err)
	}
	expectRoutes(t, rec)
	must(t, commit(b, "a2", 2, active, nodeB))
	expectRoutes(t, rec, route(nodeB, 2, routes.PrefActive))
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
	must(t, commit(b, "a1", 1, active, nodeA))
	leading.Store(false)
	puts := st.puts
	if err := commit(b, "a2", 2, target, nodeB); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit while not leading: %v, want Unavailable", err)
	}
	if _, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, HostAddresses: []string{nodeA}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fence while not leading: %v, want Unavailable", err)
	}
	if st.puts != puts {
		t.Fatalf("%d writes while not leading", st.puts-puts)
	}
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))

	// Another writer's subject in the store, which a resync would adopt.
	writer, err := New(context.Background(), Config{Store: st.MemoryStore, Originator: &recorder{}})
	must(t, err)
	_, err = writer.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: "o1", Subject: &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}, Epoch: 1, Mode: active, Binding: bindingOf(nodeB, "02:ec:00:00:00:02"),
		Context: evpncontext.Context{VNI: 10001, MAC: "02:ec:00:00:00:02", IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}.Encode(),
	})
	must(t, err)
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
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
}

// TestCommitRefusesAMACAnotherSubjectUses (re-review m1): two subjects'
// live attachments never share a MAC on one VNI (their routes would
// compete as one host's moves); the second Commit is CONFLICT. Another
// VNI, or once the first is withdrawn, it is free.
func TestCommitRefusesAMACAnotherSubjectUses(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	commitOther := func(machine, id string, vni uint32) error {
		c := evpncontext.Context{VNI: vni, MAC: mac, IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}.Encode()
		_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"},
			Epoch: 1, Mode: active, Context: c, Binding: bindingOf(nodeB, mac)})
		return err
	}
	if err := commitOther("m2", "o1", 10001); eristatus.Reason(err) != eristatus.ReasonConflict || !strings.HasPrefix(status.Convert(err).Message(), MACInUse+": ") {
		t.Fatalf("Commit of a MAC another subject uses on the VNI: %v, want CONFLICT with a message starting %q (core shows it as BindingConflict)", err, MACInUse+": ")
	}
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
	must(t, commitOther("m3", "o3", 10002))
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "a1", Subject: subj, Epoch: 1})
	must(t, err)
	if err := commitOther("m2", "o1", 10001); err != nil {
		t.Fatalf("Commit of the MAC once the other subject's attachment was withdrawn: %v", err)
	}
}

// suppressedPair commits m1's a1 and m2's o1 on nodeA and fences m1 up to
// epoch 1 with nodeA's address: o1 is cut off. Its Commit is accepted
// and held (re-review P1): not originated while the node is cut off, at
// once when the fence ends; not FENCED, which core holds for good.
func suppressedPair(t *testing.T, b *Backend, rec *recorder) (commitOther func() error) {
	t.Helper()
	other := &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	otherCtx := evpncontext.Context{VNI: 10001, MAC: "02:ec:00:00:00:02", IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}.Encode()
	commitOther = func() error {
		_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "o1", Subject: other, Epoch: 1, Mode: active, Context: otherCtx, Binding: bindingOf(nodeA, "02:ec:00:00:00:02"),
		})
		return err
	}
	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, commitOther())
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{nodeA}})
	must(t, err)
	expectRoutes(t, rec)
	must(t, commitOther())
	expectRoutes(t, rec)
	return commitOther
}

var otherRoute = routes.Route{Kind: routes.MACIP, VNI: 10001, Node: nodeA, MAC: "02:ec:00:00:00:02", IP: "10.10.0.3", LocalPref: routes.PrefActive, Epoch: 1}

// recover commits machine's next epoch (2) on nodeB: its recovery.
func recoverOn(t *testing.T, b *Backend, s *corev1alpha1.NetworkSubject, mac string) {
	t.Helper()
	c := evpncontext.Context{VNI: 10001, MAC: mac, IP: "10.10.0.9", PrefixLen: 24, MTU: 1450}.Encode()
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: s.GetMachineId() + "-e2", Subject: s, Epoch: 2, Mode: active, Context: c, Binding: bindingOf(nodeB, mac),
	})
	must(t, err)
}

// TestAnAddressFenceLiftsWithItsUnfence (final review I3, re-review m2):
// the address suppression of another subject's attachment lasts until
// every subject whose Fence carried the address was unfenced after its
// recovery (a live attachment above the fenced epoch); an Unfence without
// one (the Fence went because its Machine was deleted) lifts nothing. The
// fenced subject's own attachment stays fenced.
func TestAnAddressFenceLiftsWithItsUnfence(t *testing.T) {
	b, _, rec := newBackend(t)
	commitOther := suppressedPair(t, b, rec)
	third := &corev1alpha1.NetworkSubject{MachineId: "m3", Interface: "eth0"}
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: third, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{nodeA}})
	must(t, err)
	_, err = b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
	must(t, err)
	must(t, commitOther())
	if slices.Contains(rec.routes(), otherRoute) {
		t.Fatal("an Unfence without a recovery ended the address fence")
	}
	recoverOn(t, b, subj, "02:ec:00:00:00:11") // m1 recovers after its Unfence
	recoverOn(t, b, third, "02:ec:00:00:00:13")
	if slices.Contains(rec.routes(), otherRoute) {
		t.Fatal("m2's attachment is originated while m3's Fence still stands")
	}
	_, err = b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: third}) // m3 recovered before
	must(t, err)
	if !slices.Contains(rec.routes(), otherRoute) {
		t.Fatalf("routes %+v: m2's attachment did not come back", rec.routes())
	}
	must(t, commitOther())
	if err := commit(b, "a1", 1, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced && eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("the fenced subject's own Commit after the Unfence: %v, want FENCED or STALE_EPOCH", err)
	}
}

// TestAnAddressFenceExpires (final review I3, re-review m2): the address
// suppression lasts AddressFenceDuration since the first Fence of each
// fenced subject that carried the address; an Unfence without a recovery
// does not end it sooner.
func TestAnAddressFenceExpires(t *testing.T) {
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	b, err := New(context.Background(), Config{Store: st, Originator: rec, AddressFenceDuration: 3 * time.Hour, Now: func() time.Time { return now }})
	must(t, err)
	commitOther := suppressedPair(t, b, rec)
	_, err = b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
	must(t, err)
	now = now.Add(3*time.Hour - time.Second)
	b.resync(context.Background())
	expectRoutes(t, rec)
	now = now.Add(2 * time.Second)
	b.resync(context.Background())
	expectRoutes(t, rec, otherRoute)
	must(t, commitOther())
}

// lost fences s up to upTo as the subject of a host lost at addrs.
func lost(b *Backend, s *corev1alpha1.NetworkSubject, upTo int64, addrs ...string) error {
	resp, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: s, UpToEpoch: upTo, Reason: "HostLost", HostAddresses: addrs})
	if why := resp.GetHostNotCutOff(); why != "" {
		return errors.New("the host was not cut off: " + why)
	}
	return err
}

// notCutOff fences as lost does, and returns why that did not cut the host
// off ("": it did). The call itself must be OK.
func notCutOff(t *testing.T, b *Backend, s *corev1alpha1.NetworkSubject, upTo int64, addrs ...string) string {
	t.Helper()
	resp, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: s, UpToEpoch: upTo, Reason: "HostLost", HostAddresses: addrs})
	must(t, err)
	return resp.GetHostNotCutOff()
}

// TestAFenceThatMissesTheHostSaysSo: the backend declares address-fencing,
// so an answer to a Fence with host addresses that has no host_not_cut_off
// says that the lost host is cut off. One whose addresses do not name the
// VTEP its interface was committed on (a --storage-address without it) names
// both there, however often it is repeated; the interface itself is fenced
// all the same. With the VTEP among the addresses it is empty, and the
// host's other attachments go too.
func TestAFenceThatMissesTheHostSaysSo(t *testing.T) {
	b, st, rec := newBackend(t)
	info, err := b.identity.GetInfo(context.Background(), &identityv1alpha1.GetInfoRequest{})
	must(t, err)
	if got := info.GetCapabilities()[capability.AddressFencing]; got != "true" {
		t.Fatalf("%s = %q, want true", capability.AddressFencing, got)
	}
	other := &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	must(t, commit(b, "a1", 1, active, nodeA))
	_, err = b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{AttachmentId: "o1", Subject: other, Epoch: 1, Mode: active,
		Context: gctxOf("02:ec:00:00:00:02"), Binding: bindingOf(nodeA, "02:ec:00:00:00:02")})
	must(t, err)
	for range 2 {
		if why := notCutOff(t, b, subj, 1, "198.51.100.7", "2001:db8::7"); !strings.Contains(why, nodeA) || !strings.Contains(why, "198.51.100.7") {
			t.Fatalf("a Fence that misses the host says %q, want its VTEP and the addresses named", why)
		}
	}
	otherRoute := route(nodeA, 1, routes.PrefActive)
	otherRoute.MAC = "02:ec:00:00:00:02"
	expectRoutes(t, rec, otherRoute)
	if err := commit(b, "a1", 1, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced {
		t.Fatalf("the fenced interface's Commit: %v, want FENCED", err)
	}
	if why := notCutOff(t, b, subj, 1, "not-an-ip"); !strings.Contains(why, "not-an-ip") {
		t.Fatalf("a Fence with no usable address says %q, want it named", why)
	}
	must(t, lost(b, subj, 1, "198.51.100.7", nodeA))
	expectRoutes(t, rec)
	puts := st.puts
	must(t, lost(b, subj, 1, "198.51.100.7", nodeA))
	if st.puts != puts {
		t.Fatal("a repeated Fence wrote")
	}
}

// TestAFenceNeedsOnlyTheLostHost: what else a Fence covers does not fail
// it: a failed migration's target on a live host, an epoch an earlier
// Fence cut off with its host, a withdrawn attachment, or no attachment.
func TestAFenceNeedsOnlyTheLostHost(t *testing.T) {
	b, _, _ := newBackend(t)
	must(t, lost(b, &corev1alpha1.NetworkSubject{MachineId: "never-committed", Interface: "eth0"}, 1, "198.51.100.7"))

	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, commit(b, "a2", 2, target, nodeB))
	must(t, lost(b, subj, 2, nodeA))
	// Epoch 3 was lost with its host before its Commit; a1 is still held on
	// nodeA, which the earlier Fence cut off, and a2 was withdrawn.
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "a2", Subject: subj, Epoch: 2})
	must(t, err)
	must(t, lost(b, subj, 3, "192.0.2.3"))
}

// TestAHostLossCostsLinearWrites (re-review N1): every one of 100
// interfaces on a lost host is fenced with the host's address; the
// Fences take one write each, not one per interface of the host, and a
// repeated Fence writes nothing (nor restarts the address fence's time).
func TestAHostLossCostsLinearWrites(t *testing.T) {
	const n = 100
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	b, err := New(context.Background(), Config{Store: st, Originator: rec, AddressFenceDuration: time.Hour, Now: func() time.Time { return now }})
	must(t, err)
	subject := func(i int) *corev1alpha1.NetworkSubject {
		return &corev1alpha1.NetworkSubject{MachineId: fmt.Sprintf("m%d", i), Interface: "eth0"}
	}
	for i := range n {
		c := evpncontext.Context{VNI: 10001, MAC: fmt.Sprintf("02:ec:00:00:%02x:%02x", i>>8, i&0xff), IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}
		_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{AttachmentId: fmt.Sprintf("a%d", i), Subject: subject(i),
			Epoch: 1, Mode: active, Context: c.Encode(), Binding: bindingOf(nodeA, c.MAC)})
		must(t, err)
	}
	fence := func(i int) {
		_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subject(i), UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{nodeA}})
		must(t, err)
	}
	puts := st.puts
	for i := range n {
		fence(i)
	}
	t.Logf("fencing %d interfaces of a lost host: %d writes", n, st.puts-puts)
	if got := st.puts - puts; got > 2*n {
		t.Fatalf("fencing %d interfaces of a lost host took %d writes, want O(%d)", n, got, n)
	}
	expectRoutes(t, rec)
	puts = st.puts
	now = now.Add(30 * time.Minute)
	for i := range n {
		fence(i)
	}
	if got := st.puts - puts; got != 0 {
		t.Fatalf("repeated Fences took %d writes, want none", got)
	}
	// The repeat restarted no time: the address fence ends an hour after
	// the first Fences.
	now = now.Add(30*time.Minute + time.Second)
	b.resync(context.Background())
	if len(rec.routes()) != 0 {
		t.Fatalf("routes %+v: the epoch-fenced attachments came back", rec.routes())
	}
	if got := st.puts - puts; got > n {
		t.Fatalf("the expiry took %d writes, want at most one per fencer", got)
	}
}

// TestARecoveryBackOnTheFencedHostEndsItsAddressFence (re-review P1):
// after a CellLost (no quarantine) the fenced Machines recover onto the
// same host. A Commit above the subject's own fenced epoch on the fenced
// node comes from that host's computelet after the Fence: the host lives, so
// every address fence of the node ends, its route is originated, and the
// other attachments held there (committed while cut off) come back at
// once. A repeated Fence afterwards cuts nothing off again. That the node is
// the host's is known only of a host the Commit names: one without is held,
// and ends nothing.
func TestARecoveryBackOnTheFencedHostEndsItsAddressFence(t *testing.T) {
	b, st, rec := newBackend(t)
	commitOther := suppressedPair(t, b, rec) // m1 fenced with nodeA; m2's o1 held
	third := &corev1alpha1.NetworkSubject{MachineId: "m3", Interface: "eth0"}
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: third, UpToEpoch: 1, Reason: "CellLost", HostAddresses: []string{nodeA}})
	must(t, err)
	c := evpncontext.Context{VNI: 10001, MAC: "02:ec:00:00:00:21", IP: "10.10.0.21", PrefixLen: 24, MTU: 1450}.Encode()
	recovery := &networkruntimev1alpha1.CommitRequest{
		AttachmentId: "a2", Subject: subj, Epoch: 2, Mode: active, Context: c, Binding: bindingOf(nodeA, "02:ec:00:00:00:21"),
	}
	_, err = b.Commit(context.Background(), recovery)
	must(t, err)
	expectRoutes(t, rec)
	// Nor does it repeated with its host, assessed or not: it is done already.
	recovery.Host = hostA
	_, err = b.Commit(context.Background(), recovery)
	must(t, err)
	assess(t, b, targetOf(hostA, nodeA))
	_, err = b.Commit(context.Background(), recovery)
	must(t, err)
	expectRoutes(t, rec)
	// The next epoch there does, and its host has to be the node's.
	_, err = b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "a2", Subject: subj, Epoch: 2})
	must(t, err)
	recovery.AttachmentId, recovery.Epoch, recovery.Host = "a3", 3, hostB
	_, err = b.Commit(context.Background(), recovery)
	refused(t, "a Commit whose host was not assessed", err, "", codes.Unavailable)
	expectRoutes(t, rec)
	recovery.Host = hostA
	_, err = b.Commit(context.Background(), recovery)
	must(t, err)
	recovered := routes.Route{Kind: routes.MACIP, VNI: 10001, Node: nodeA, MAC: "02:ec:00:00:00:21", IP: "10.10.0.21", LocalPref: routes.PrefActive, Epoch: 3}
	expectRoutes(t, rec, recovered, otherRoute)
	must(t, commitOther())
	puts := st.puts
	for _, s := range []*corev1alpha1.NetworkSubject{subj, third} {
		_, err = b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: s, UpToEpoch: 1, Reason: "CellLost", HostAddresses: []string{nodeA}})
		must(t, err)
	}
	if st.puts != puts {
		t.Fatalf("repeated Fences after the host proved alive took %d writes, want none", st.puts-puts)
	}
	expectRoutes(t, rec, recovered, otherRoute)
	if err := commit(b, "a1", 1, active, nodeA); eristatus.Reason(err) != eristatus.ReasonFenced && eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("the fenced epoch's Commit: %v, want FENCED or STALE_EPOCH", err)
	}
}

// TestAnExpiredAddressFenceIsNotRenewed (re-review m3): a Fence repeated
// after the address fence expired is a no-op: no write, the host stays
// reachable.
func TestAnExpiredAddressFenceIsNotRenewed(t *testing.T) {
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	b, err := New(context.Background(), Config{Store: st, Originator: rec, AddressFenceDuration: time.Hour, Now: func() time.Time { return now }})
	must(t, err)
	suppressedPair(t, b, rec)
	now = now.Add(time.Hour)
	b.resync(context.Background())
	expectRoutes(t, rec, otherRoute)
	puts := st.puts
	_, err = b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{nodeA}})
	must(t, err)
	if st.puts != puts {
		t.Fatalf("a Fence repeated after the expiry took %d writes, want none", st.puts-puts)
	}
	expectRoutes(t, rec, otherRoute)
}
