// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fabric is the evpn provider's NetworkRuntime backend: it commits,
// promotes, withdraws and fences network attachments (ERI backend tier,
// through eri/subject), keeps each subject's state in a Store
// (FabricSubjects), and originates the fabric's routes through a speaker:
//   - a subject's active holder's MAC/IP route at PrefActive, its migration
//     target's at PrefTarget, none for a superseded, fenced, withdrawn or
//     suppressed holder (routes.ForSubject);
//   - an IMET route for every (VNI, node) that has a MAC/IP route.
//
// A Fence withdraws every route of the subject at or below its epoch, for
// good, and, with host_addresses, suppresses every attachment whose node
// is one of them: hosts never originate, so this cuts a lost host off. The
// suppression of other subjects' attachments is lifted once every subject
// whose Fence carried the address is unfenced, or Config.AddressFenceDuration
// after the last such Fence.
//
// One backend writes at a time: the leader's, with its leader token
// (NextLeaderToken). New stamps the token on every stored subject before
// it serves (Store.Claim), so the previous leader's writes of them are
// refused from then on (it is Deposed at its first refused write); Run
// looks at every subject again each ResyncInterval (Store.Changed: from a
// cache, reading and stamping only what changed), adopting any another
// writer created; and with Config.Leading every verb first checks that
// the process still leads.
package fabric

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/netip"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/identity"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// MACInUse starts the message of a Commit refused (CONFLICT) because
// another subject's live attachment has the binding's MAC on the VNI. Core
// shows every CONFLICT as the grant's Ready=False/BindingConflict, with
// this message.
const MACInUse = "MACInUse"

// Originator originates the fabric's routes: a speaker.
type Originator interface {
	// Sync originates desired, as far as it can, and reports what it
	// could not.
	Sync(ctx context.Context, desired []routes.Route) error
	// Update originates desired and withdraws the routes of the keys in
	// withdraw that desired has not; every other route stays as it is.
	Update(ctx context.Context, desired []routes.Route, withdraw []string) error
	// Holds returns the route of key it originates.
	Holds(key string) (routes.Route, bool)
}

// Config configures a Backend.
type Config struct {
	Store      Store
	Originator Originator
	// ResyncInterval is how often the routes are synced again, whatever
	// changed. Default 10 s.
	ResyncInterval time.Duration
	Log            *slog.Logger
	// Leading, when set, reports whether this process may still act as the
	// leader (nil: it may). Every verb, and every resync, asks it first: a
	// process that was paused past its lease's renewal refuses to write or
	// originate before its leader election noticed.
	Leading func() error
	// Machines, when set, returns the UIDs of every Machine that exists, read
	// live: a subject whose Machine is not among them and whose attachments
	// are all withdrawn is deleted from the store every GCInterval (default
	// 5 min). A Machine UID is never used again.
	Machines   func(ctx context.Context) (map[string]bool, error)
	GCInterval time.Duration
	// AddressFenceDuration bounds an address fence (FenceRequest.host_addresses):
	// the attachments of other subjects it suppressed come back this long
	// after the last Fence that carried their node's address, unfenced or
	// not. Default 3 h.
	AddressFenceDuration time.Duration
	// Now is the clock (tests); default time.Now.
	Now func() time.Time
}

// Backend is the NetworkRuntime server.
type Backend struct {
	networkruntimev1alpha1.UnimplementedNetworkRuntimeServer
	identity identity.Server
	cfg      Config

	// mu serializes every call: it guards x, stale, the store and the
	// originator.
	mu sync.Mutex
	// x holds the subjects and what they originate.
	x *index
	// stale are the keys of subjects to read again before their next use: a
	// write of theirs failed.
	stale map[string]bool

	// deposed is closed when the store refused a write for a newer
	// leader's token (ErrDeposed).
	deposed     chan struct{}
	deposedOnce sync.Once
}

// New claims every subject in the store (Store.Claim: each is stamped with
// this leader's token, so a deposed leader cannot write any of them any
// more) and originates their routes, so a restarted backend serves only
// once its speaker holds its state again. A route the speaker refuses does
// not stop it (Run retries it); a verb of that route's subject is
// Unavailable until the speaker holds it.
func New(ctx context.Context, cfg Config) (*Backend, error) {
	if cfg.Store == nil || cfg.Originator == nil {
		return nil, errors.New("fabric: Store and Originator are required")
	}
	if cfg.ResyncInterval <= 0 {
		cfg.ResyncInterval = 10 * time.Second
	}
	if cfg.AddressFenceDuration <= 0 {
		cfg.AddressFenceDuration = 3 * time.Hour
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.GCInterval <= 0 {
		cfg.GCInterval = 5 * time.Minute
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	b := &Backend{
		cfg:      cfg,
		x:        newIndex(),
		stale:    map[string]bool{},
		deposed:  make(chan struct{}),
		identity: identity.Server{Services: []string{networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName}},
	}
	if err := b.leading(); err != nil {
		return nil, fmt.Errorf("fabric: %w", err)
	}
	if err := b.load(ctx); err != nil {
		return nil, fmt.Errorf("fabric: claiming the subjects: %w", err)
	}
	return b, nil
}

// Deposed is closed once the store refused a write because a newer leader
// wrote: the process must stop acting as the leader.
func (b *Backend) Deposed() <-chan struct{} { return b.deposed }

// leading reports whether the process may still act as the leader.
func (b *Backend) leading() error {
	select {
	case <-b.deposed:
		return ErrDeposed
	default:
	}
	if b.cfg.Leading == nil {
		return nil
	}
	if err := b.cfg.Leading(); err != nil {
		return fmt.Errorf("not the leader: %w", err)
	}
	return nil
}

// failed notes a store error: ErrDeposed deposes the backend.
func (b *Backend) failed(err error) {
	if errors.Is(err, ErrDeposed) {
		b.deposedOnce.Do(func() {
			b.cfg.Log.Error("a newer leader wrote the fabric's state: this process is deposed and refuses every verb", "reason", "Deposed", "error", err)
			close(b.deposed)
		})
	}
}

// load claims every stored subject (Store.Claim), takes them as its own
// state, the subjects another writer created or changed included, and
// originates their routes. Called with mu held, or before b is shared.
func (b *Backend) load(ctx context.Context) error {
	all, err := b.cfg.Store.Claim(ctx)
	if err != nil && !onlyUndecodable(err) {
		b.failed(err)
		return err
	}
	x := newIndex()
	for _, s := range all {
		x.set(s.Key(), s)
	}
	stale := map[string]bool{}
	for _, d := range undecodable(err) {
		b.cfg.Log.Error("skipping a subject that cannot be decoded: it keeps what this backend had of it, and its verbs are Unavailable until it can be read", "subject", d.Key, "object", d.Name, "error", d.Err)
		if d.Key == "" {
			continue
		}
		stale[d.Key] = true
		if old, ok := b.x.subjects[d.Key]; ok {
			x.set(d.Key, old)
		}
	}
	b.x, b.stale = x, stale
	if err := b.sync(ctx); err != nil {
		b.cfg.Log.Error("originating the stored routes", "error", err)
	}
	return nil
}

// Register installs the backend and its Identity on s.
func (b *Backend) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &b.identity)
	networkruntimev1alpha1.RegisterNetworkRuntimeServer(s, b)
}

// Run, every ResyncInterval until ctx is done, reads the subjects that
// changed (Store.Changed, which stamps them) and syncs every route: a
// sync that failed after a state change is retried, stale subjects are
// read again, and a subject
// another writer created meanwhile (a deposed leader's create, which no
// token can refuse) is adopted, stamped and originated. While the process
// may not lead (Config.Leading) it does nothing.
func (b *Backend) Run(ctx context.Context) {
	t := time.NewTicker(b.cfg.ResyncInterval)
	defer t.Stop()
	gc := time.NewTicker(b.cfg.GCInterval)
	defer gc.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			b.resync(ctx)
		case <-gc.C:
			b.collect(ctx)
		}
	}
}

// resync is one pass of Run.
func (b *Backend) resync(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		b.cfg.Log.Warn("not resyncing", "error", err)
		return
	}
	// A stale subject is read again whatever its version.
	known := make(map[string]string, len(b.x.subjects)+len(b.stale))
	for k, s := range b.x.subjects {
		known[k] = s.version
	}
	for k := range b.stale {
		known[k] = ""
	}
	changed, gone, err := b.cfg.Store.Changed(ctx, known)
	if err != nil && !onlyUndecodable(err) {
		b.failed(err)
		b.cfg.Log.Error("reading the subjects again", "error", err)
	} else {
		for _, s := range changed {
			b.x.set(s.Key(), s)
			delete(b.stale, s.Key())
		}
		for _, k := range gone {
			b.x.set(k, nil)
			delete(b.stale, k)
		}
		for _, d := range undecodable(err) {
			b.cfg.Log.Error("skipping a subject that cannot be decoded: it keeps what this backend had of it, and its verbs are Unavailable until it can be read", "subject", d.Key, "object", d.Name, "error", d.Err)
			if d.Key != "" {
				b.stale[d.Key] = true
			}
		}
		if err := b.expire(ctx); err != nil {
			b.cfg.Log.Error("lifting the expired address fences", "error", err)
		}
	}
	if err := b.sync(ctx); err != nil {
		b.cfg.Log.Error("syncing the fabric's routes", "error", err)
	}
}

// Routes returns the routes the backend originates (tests).
func (b *Backend) Routes() []routes.Route {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.x.all()
}

// sync originates the routes of every subject. Called with mu held.
func (b *Backend) sync(ctx context.Context) error {
	return b.cfg.Originator.Sync(ctx, b.x.all())
}

// subjectKey validates a request's subject.
func subjectKey(s *corev1alpha1.NetworkSubject) (machineID, iface string, err error) {
	if s.GetMachineId() == "" || s.GetInterface() == "" {
		return "", "", status.Error(codes.InvalidArgument, "the subject needs a machine_id and an interface")
	}
	return s.GetMachineId(), s.GetInterface(), nil
}

// mutate runs fn on a copy of the subject (a new one if unknown) and its
// tracker; if fn changed either, it stores the copy and keeps it. Changed
// or not, the speaker must then hold the subject's routes (enforce), so a
// retried verb whose routes did not go out the first time is not OK. fn's
// error is returned as is, and changes nothing.
//
// The backend's copy of a subject can be stale: a write whose outcome it
// never learnt (a timeout after the commit), or someone else's (another
// leader's). A failed write reads the subject again (refresh); a conflict
// applies fn once more, to the subject as stored.
func (b *Backend) mutate(ctx context.Context, machineID, iface string, fn func(*subject.Tracker, *Subject) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	key := machineID + "/" + iface
	if b.stale[key] {
		if err := b.refresh(ctx, key); err != nil {
			return status.Errorf(codes.Unavailable, "reading subject %s: %v", key, err)
		}
	}
	for attempt := 0; ; attempt++ {
		cur, known := b.x.subjects[key]
		if !known {
			cur = &Subject{MachineID: machineID, Interface: iface}
		}
		next := cur.clone()
		t, err := next.tracker()
		if err != nil {
			return status.Errorf(codes.Internal, "subject %s: %v", key, err)
		}
		if err := fn(t, next); err != nil {
			return err
		}
		next.setTracker(t)
		if !same(cur, next) && (known || !next.empty()) {
			if err := b.store(ctx, next); err != nil {
				if attempt == 0 && errors.Is(err, ErrConflict) && b.refresh(ctx, key) == nil {
					continue
				}
				_ = b.refresh(ctx, key)
				return status.Errorf(codes.Unavailable, "storing subject %s: %v", key, err)
			}
		}
		return b.enforce(ctx, keysOf(cur, next))
	}
}

// store stores s and keeps it. A failed write may have taken effect, or
// lost to someone else's: the subject is stale until read again (refresh).
// Called with mu held.
func (b *Backend) store(ctx context.Context, s *Subject) error {
	stored, err := b.cfg.Store.Put(ctx, s)
	if err != nil {
		b.stale[s.Key()] = true
		b.failed(err)
		return err
	}
	b.x.set(s.Key(), stored)
	return nil
}

// refresh reads the subject key again, keeps it as stored, and syncs the
// routes (a Fence whose write took effect withdraws at once). When it
// cannot read it, the subject stays stale: the next verb on it, and Run,
// try again. Called with mu held.
func (b *Backend) refresh(ctx context.Context, key string) error {
	s, err := b.cfg.Store.Get(ctx, key)
	if err != nil {
		b.stale[key] = true
		return err
	}
	changed := b.x.set(key, s)
	delete(b.stale, key)
	if err := b.update(ctx, changed); err != nil {
		b.cfg.Log.Error("syncing the fabric's routes", "error", err)
	}
	return nil
}

// enforce makes sure the speaker holds exactly the desired routes of keys,
// syncing the routes when it does not: a verb is done only once its
// routes are. Called with mu held.
func (b *Backend) enforce(ctx context.Context, keys []string) error {
	if b.holds(keys) {
		return nil
	}
	err := b.update(ctx, keys)
	if b.holds(keys) {
		return nil
	}
	return status.Errorf(codes.Unavailable, "the fabric's speaker does not hold the routes: %v", err)
}

// holds reports whether the speaker originates exactly the desired routes
// of keys. Called with mu held.
func (b *Backend) holds(keys []string) bool {
	for _, k := range keys {
		w, wok := b.x.desired[k]
		h, hok := b.cfg.Originator.Holds(k)
		if wok != hok || w != h {
			return false
		}
	}
	return true
}

// update originates the desired routes of keys and withdraws the others.
// Called with mu held.
func (b *Backend) update(ctx context.Context, keys []string) error {
	var desired []routes.Route
	var withdraw []string
	for _, k := range keys {
		if r, ok := b.x.desired[k]; ok {
			desired = append(desired, r)
		} else {
			withdraw = append(withdraw, k)
		}
	}
	return b.cfg.Originator.Update(ctx, desired, withdraw)
}

func grantMode(m corev1alpha1.GrantMode) (subject.Mode, error) {
	switch m {
	case corev1alpha1.GrantMode_GRANT_MODE_ACTIVE:
		return subject.Active, nil
	case corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		return subject.MigrationTarget, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "grant mode %v is not allowed", m)
	}
}

// Commit originates an attachment: its MAC/IP route from node, with the
// context's VNI and IP and the request's mac, at its epoch.
func (b *Backend) Commit(ctx context.Context, req *networkruntimev1alpha1.CommitRequest) (*networkruntimev1alpha1.CommitResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	id := req.GetAttachmentId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "Commit needs an attachment_id")
	}
	node, err := netip.ParseAddr(req.GetNode())
	if err != nil || !node.Is4() {
		return nil, status.Errorf(codes.InvalidArgument, "node %q is not an IPv4 VTEP address", req.GetNode())
	}
	mac, err := evpncontext.ParseMAC(req.GetMac())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	gctx, err := evpncontext.Decode(req.GetContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetEpoch() > math.MaxUint32 {
		return nil, status.Errorf(codes.InvalidArgument, "epoch %d does not fit the MAC Mobility sequence number", req.GetEpoch())
	}
	want := evpnv1alpha1.FabricAttachment{ID: id, Epoch: req.GetEpoch(), Node: node.String(), MAC: mac, IP: gctx.IP, VNI: int32(gctx.VNI), Context: req.GetContext()}
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		if a, ok := s.Attachments[id]; ok && a.Suppressed {
			return eristatus.Fenced("attachment %s: its node %s was fenced by address", id, a.Node)
		}
		if a, ok := s.Attachments[id]; ok && a.Fenced {
			return eristatus.Fenced("attachment %s at epoch %d was fenced", id, a.Epoch)
		}
		if err := t.Acquire(s.Key(), id, req.GetEpoch(), mode); err != nil {
			return err
		}
		if a, ok := s.Attachments[id]; ok {
			if a.Epoch != want.Epoch || a.Node != want.Node || a.MAC != want.MAC || string(a.Context) != string(want.Context) {
				return eristatus.Conflict("attachment %s is already committed with a different node, mac or context", id)
			}
			return nil
		}
		if other := b.macUser(s.Key(), want); other != "" {
			return eristatus.Conflict("%s: mac %s is in use on VNI %d by another interface (subject %s): give this interface another mac", MACInUse, want.MAC, want.VNI, other)
		}
		s.Attachments[id] = want
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.CommitResponse{}, nil
}

// macUser returns the key of another subject than key whose routes carry
// a's MAC on a's VNI (a live attachment: neither withdrawn, fenced,
// suppressed nor superseded), "" if none. Called with mu held.
func (b *Backend) macUser(key string, a evpnv1alpha1.FabricAttachment) string {
	return b.x.user(key, uint32(a.VNI), a.MAC)
}

// Withdraw withdraws an attachment's route. Like every cleanup verb it
// never fails, except when the state cannot be stored.
func (b *Backend) Withdraw(ctx context.Context, req *networkruntimev1alpha1.WithdrawRequest) (*networkruntimev1alpha1.WithdrawResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return &networkruntimev1alpha1.WithdrawResponse{}, nil
	}
	id := req.GetAttachmentId()
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		t.Release(s.Key(), id)
		if a, ok := s.Attachments[id]; ok {
			a.Released = true
			s.Attachments[id] = a
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.WithdrawResponse{}, nil
}

// Promote makes a migration target active: its route goes to PrefActive
// and the source's is withdrawn.
func (b *Backend) Promote(ctx context.Context, req *networkruntimev1alpha1.PromoteRequest) (*networkruntimev1alpha1.PromoteResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	id := req.GetAttachmentId()
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		a, ok := s.Attachments[id]
		if !ok {
			return status.Errorf(codes.NotFound, "attachment %s of subject %s is unknown", id, s.Key())
		}
		if a.Epoch != req.GetEpoch() {
			return eristatus.Conflict("attachment %s is committed at epoch %d, not %d", id, a.Epoch, req.GetEpoch())
		}
		return t.Promote(s.Key(), req.GetEpoch())
	})
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.PromoteResponse{}, nil
}

// Fence revokes the subject's holders up to up_to_epoch, withdrawing their
// routes, and suppresses every attachment, of every subject, whose node is
// one of host_addresses: hosts never originate, so this cuts a lost host
// off. The suppression of another subject's attachment is bounded: it is
// lifted once every subject whose Fence carried the node's address is
// unfenced, or Config.AddressFenceDuration after the last such Fence.
func (b *Backend) Fence(ctx context.Context, req *networkruntimev1alpha1.FenceRequest) (*networkruntimev1alpha1.FenceResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		if err := t.Fence(s.Key(), req.GetUpToEpoch()); err != nil {
			return err
		}
		// Revoked for good: an Unfence lowers the watermark, and must not
		// bring them back.
		for id, a := range s.Attachments {
			if a.Epoch <= req.GetUpToEpoch() && !a.Released && !a.Fenced {
				a.Fenced = true
				s.Attachments[id] = a
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := b.suppress(ctx, machineID+"/"+iface, req.GetUpToEpoch(), req.GetHostAddresses()); err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.FenceResponse{}, nil
}

// suppress marks every attachment whose node is one of addrs suppressed
// by fencer (the fenced subject's key), now, in every subject, stores
// those it changed, and makes sure the speaker no longer originates any
// of them (a retried Fence included).
func (b *Backend) suppress(ctx context.Context, fencer string, upTo int64, addrs []string) error {
	if len(addrs) == 0 {
		return nil
	}
	nodes := map[string]bool{}
	for _, a := range addrs {
		if ip, err := netip.ParseAddr(a); err == nil {
			nodes[ip.Unmap().String()] = true
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	b.missed(fencer, upTo, nodes, addrs)
	if len(nodes) == 0 {
		return nil
	}
	now := metav1.NewTime(b.cfg.Now())
	var keys []string
	for _, k := range slices.Sorted(maps.Keys(b.x.subjects)) {
		cur := b.x.subjects[k]
		var next *Subject
		for id, a := range cur.Attachments {
			if !nodes[a.Node] {
				continue
			}
			keys = append(keys, keysOf(&Subject{Attachments: map[string]evpnv1alpha1.FabricAttachment{id: a}})...)
			if a.Released {
				continue
			}
			if next == nil {
				next = cur.clone()
			}
			a = *a.DeepCopy()
			a.Suppressed, a.SuppressedAt = true, &now
			if !slices.Contains(a.SuppressedBy, fencer) {
				a.SuppressedBy = append(a.SuppressedBy, fencer)
				slices.Sort(a.SuppressedBy)
			}
			next.Attachments[id] = a
		}
		if next == nil || same(cur, next) {
			continue
		}
		if err := b.store(ctx, next); err != nil {
			_ = b.refresh(ctx, next.Key())
			return status.Errorf(codes.Unavailable, "storing subject %s: %v", next.Key(), err)
		}
		b.cfg.Log.Info("fenced a node by address: its attachments are suppressed", "subject", next.Key(), "fencedSubject", fencer)
	}
	return b.enforce(ctx, keys)
}

// missed warns of every attachment of the fenced subject, at or below
// upTo and not withdrawn, whose node (its VTEP) is none of the Fence's host
// addresses: the address fence does not cut that host off. The poollet's
// --storage-address must include the host's VTEP address. FenceResponse
// has no field to carry it, so it is only logged. Called with mu held.
func (b *Backend) missed(fencer string, upTo int64, nodes map[string]bool, addrs []string) {
	s, ok := b.x.subjects[fencer]
	if !ok {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(s.Attachments)) {
		if a := s.Attachments[id]; a.Epoch <= upTo && !a.Released && !nodes[a.Node] {
			b.cfg.Log.Warn("an address fence does not include the VTEP of a fenced attachment: that host is not cut off by address (does the poollet's --storage-address list the VTEP address?)",
				"subject", fencer, "attachment", id, "epoch", a.Epoch, "vtep", a.Node, "hostAddresses", addrs)
		}
	}
}

// Unfence lifts the subject's fence for new holders, and its address
// fence (the suppression it carried) from every attachment no other
// fenced subject's address fence holds. Its fenced attachments stay so.
func (b *Backend) Unfence(ctx context.Context, req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		t.Unfence(s.Key())
		return nil
	})
	if err != nil {
		return nil, err
	}
	fencer := machineID + "/" + iface
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return nil, status.Errorf(codes.Unavailable, "%v", err)
	}
	err = b.lift(ctx, "its fenced subject "+fencer+" was unfenced", func(a *evpnv1alpha1.FabricAttachment) bool {
		if !slices.Contains(a.SuppressedBy, fencer) {
			return false
		}
		a.SuppressedBy = slices.DeleteFunc(slices.Clone(a.SuppressedBy), func(s string) bool { return s == fencer })
		return true
	})
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.UnfenceResponse{}, nil
}

// expire lifts every address fence older than Config.AddressFenceDuration.
// A suppression without a time (stored before it had one) starts its
// time now. Called with mu held.
func (b *Backend) expire(ctx context.Context) error {
	now := b.cfg.Now()
	return b.lift(ctx, "its address fence expired", func(a *evpnv1alpha1.FabricAttachment) bool {
		switch {
		case a.SuppressedAt == nil:
			a.SuppressedAt = &metav1.Time{Time: now}
			return true
		case !now.Before(a.SuppressedAt.Add(b.cfg.AddressFenceDuration)):
			a.SuppressedBy = nil
			return true
		}
		return false
	})
}

// lift applies fn to every suppressed attachment and lifts the suppression
// of those fn left without a fenced subject (SuppressedBy), storing each
// subject changed and making sure the speaker holds their routes again.
// A subject it cannot store stays as it was and is read again; the error
// says so. Called with mu held.
func (b *Backend) lift(ctx context.Context, why string, fn func(*evpnv1alpha1.FabricAttachment) bool) error {
	var keys []string
	var errs []error
	for _, k := range slices.Sorted(maps.Keys(b.x.suppressed)) {
		cur, ok := b.x.subjects[k]
		if !ok || b.stale[k] {
			continue
		}
		next := cur.clone()
		changed, lifted := false, false
		for id, a := range next.Attachments {
			if !a.Suppressed || !fn(&a) {
				continue
			}
			if len(a.SuppressedBy) == 0 {
				a.Suppressed, a.SuppressedBy, a.SuppressedAt = false, nil, nil
				lifted = true
			}
			next.Attachments[id] = a
			changed = true
		}
		if !changed {
			continue
		}
		if err := b.store(ctx, next); err != nil {
			_ = b.refresh(ctx, k)
			errs = append(errs, fmt.Errorf("storing subject %s: %w", k, err))
			continue
		}
		if lifted {
			b.cfg.Log.Info("lifted an address fence of a subject's attachments", "subject", k, "reason", why)
		}
		keys = append(keys, keysOf(cur, next)...)
	}
	if err := b.enforce(ctx, keys); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return status.Errorf(codes.Unavailable, "%v", errors.Join(errs...))
	}
	return nil
}

// collectable reports whether s holds nothing live: every attachment is
// withdrawn.
func collectable(s *Subject) bool {
	for _, a := range s.Attachments {
		if !a.Released {
			return false
		}
	}
	return true
}

// collect deletes the stored subjects whose Machine is gone
// (Config.Machines) and whose attachments are all withdrawn. The Machines
// are listed without holding mu; each delete is conditional on the version
// the subject had when it was found collectable, so one that changed
// meanwhile stays.
func (b *Backend) collect(ctx context.Context) {
	if b.cfg.Machines == nil {
		return
	}
	b.mu.Lock()
	candidates := map[string]*Subject{}
	if b.leading() == nil {
		for k, s := range b.x.subjects {
			if !b.stale[k] && collectable(s) {
				candidates[k] = s
			}
		}
	}
	b.mu.Unlock()
	if len(candidates) == 0 {
		return
	}
	machines, err := b.cfg.Machines(ctx)
	if err != nil {
		b.cfg.Log.Error("listing the Machines to collect the subjects of gone ones", "error", err)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return
	}
	for k, s := range candidates {
		if machines[s.MachineID] || b.x.subjects[k] != s {
			continue
		}
		if err := b.cfg.Store.Delete(ctx, s); err != nil {
			b.failed(err)
			b.stale[k] = true
			b.cfg.Log.Error("deleting the subject of a gone Machine", "subject", k, "error", err)
			continue
		}
		b.x.set(k, nil)
		b.cfg.Log.Info("deleted the subject of a gone Machine: its attachments were all withdrawn", "subject", k)
	}
}
