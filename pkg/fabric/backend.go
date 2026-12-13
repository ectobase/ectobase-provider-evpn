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
// A Fence withdraws every route of the subject at or below its epoch and,
// with host_addresses, suppresses every attachment whose node is one of
// them, for good: hosts never originate, so this cuts a lost host off.
//
// One backend writes at a time: the leader's, with its leader token
// (NextLeaderToken). New stamps the token on every stored subject before
// it serves (Store.Claim), so the previous leader's writes of them are
// refused from then on (it is Deposed at its first refused write); Run
// reads every subject again each ResyncInterval, adopting any another
// writer created; and with Config.Leading every verb first checks that
// the process still leads.
package fabric

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

// Originator originates the fabric's routes: a speaker.
type Originator interface {
	// Sync originates desired, as far as it can, and reports what it
	// could not.
	Sync(ctx context.Context, desired []routes.Route) error
	// Announced returns the routes it originates.
	Announced() []routes.Route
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
}

// Backend is the NetworkRuntime server.
type Backend struct {
	networkruntimev1alpha1.UnimplementedNetworkRuntimeServer
	identity identity.Server
	cfg      Config

	// mu serializes every call: it guards subjects, stale, the store and
	// the originator.
	mu       sync.Mutex
	subjects map[string]*Subject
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
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	b := &Backend{
		cfg:      cfg,
		subjects: map[string]*Subject{},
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
	if err != nil {
		b.failed(err)
		return err
	}
	subjects := make(map[string]*Subject, len(all))
	for _, s := range all {
		subjects[s.Key()] = s
	}
	b.subjects, b.stale = subjects, map[string]bool{}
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

// Run, every ResyncInterval until ctx is done, claims and reads every
// subject again (load) and syncs the routes: a sync that failed after a
// state change is retried, stale subjects are read again, and a subject
// another writer created meanwhile (a deposed leader's create, which no
// token can refuse) is adopted, stamped and originated. While the process
// may not lead (Config.Leading) it does nothing.
func (b *Backend) Run(ctx context.Context) {
	t := time.NewTicker(b.cfg.ResyncInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			b.mu.Lock()
			if err := b.leading(); err != nil {
				b.cfg.Log.Warn("not resyncing", "error", err)
			} else if err := b.load(ctx); err != nil {
				b.cfg.Log.Error("reading the subjects again", "error", err)
				if err := b.sync(ctx); err != nil {
					b.cfg.Log.Error("syncing the fabric's routes", "error", err)
				}
			}
			b.mu.Unlock()
		}
	}
}

// Routes returns the routes the backend originates (tests).
func (b *Backend) Routes() []routes.Route {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.desired()
}

func (b *Backend) desired() []routes.Route {
	var macip []routes.Route
	for _, s := range b.subjects {
		macip = append(macip, s.routes()...)
	}
	return routes.Fabric(macip)
}

// sync originates the routes of every subject. Called with mu held.
func (b *Backend) sync(ctx context.Context) error {
	return b.cfg.Originator.Sync(ctx, b.desired())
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
		cur, known := b.subjects[key]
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
		return b.enforce(ctx, routeKeys(cur, next))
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
	b.subjects[s.Key()] = stored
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
	if s == nil {
		delete(b.subjects, key)
	} else {
		b.subjects[key] = s
	}
	delete(b.stale, key)
	if err := b.sync(ctx); err != nil {
		b.cfg.Log.Error("syncing the fabric's routes", "error", err)
	}
	return nil
}

// routeKeys returns the keys of the MAC/IP routes the attachments of ss
// may have.
func routeKeys(ss ...*Subject) []string {
	var keys []string
	for _, s := range ss {
		for _, a := range s.Attachments {
			keys = append(keys, routes.Route{Kind: routes.MACIP, VNI: uint32(a.VNI), Node: a.Node, MAC: a.MAC, IP: a.IP}.Key())
		}
	}
	return keys
}

// enforce makes sure the speaker holds exactly the desired routes of keys,
// syncing the routes when it does not: a verb is done only once its
// routes are. Called with mu held.
func (b *Backend) enforce(ctx context.Context, keys []string) error {
	if b.holds(keys) {
		return nil
	}
	err := b.sync(ctx)
	if b.holds(keys) {
		return nil
	}
	return status.Errorf(codes.Unavailable, "the fabric's speaker does not hold the routes: %v", err)
}

// holds reports whether the speaker originates exactly the desired routes
// of keys. Called with mu held.
func (b *Backend) holds(keys []string) bool {
	want, have := map[string]routes.Route{}, map[string]routes.Route{}
	for _, r := range b.desired() {
		want[r.Key()] = r
	}
	for _, r := range b.cfg.Originator.Announced() {
		have[r.Key()] = r
	}
	for _, k := range keys {
		w, wok := want[k]
		h, hok := have[k]
		if wok != hok || w != h {
			return false
		}
	}
	return true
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
			return eristatus.Conflict("mac %s is in use on VNI %d by subject %s", want.MAC, want.VNI, other)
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
	for k, s := range b.subjects {
		if k == key {
			continue
		}
		for _, r := range s.routes() {
			if r.VNI == uint32(a.VNI) && r.MAC == a.MAC {
				return k
			}
		}
	}
	return ""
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
// routes, and suppresses for good every attachment whose node is one of
// host_addresses.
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
	if err := b.suppress(ctx, req.GetHostAddresses()); err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.FenceResponse{}, nil
}

// suppress marks every attachment whose node is one of addrs suppressed,
// in every subject, stores those it changed, and makes sure the speaker
// no longer originates any of them (a retried Fence included).
func (b *Backend) suppress(ctx context.Context, addrs []string) error {
	nodes := map[string]bool{}
	for _, a := range addrs {
		if ip, err := netip.ParseAddr(a); err == nil {
			nodes[ip.Unmap().String()] = true
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	var fenced []*Subject
	for _, cur := range b.subjects {
		next := cur.clone()
		for id, a := range next.Attachments {
			if nodes[a.Node] {
				fenced = append(fenced, &Subject{Attachments: map[string]evpnv1alpha1.FabricAttachment{id: a}})
			}
			if nodes[a.Node] && !a.Suppressed && !a.Released {
				a.Suppressed = true
				next.Attachments[id] = a
			}
		}
		if same(cur, next) {
			continue
		}
		if err := b.store(ctx, next); err != nil {
			_ = b.refresh(ctx, next.Key())
			return status.Errorf(codes.Unavailable, "storing subject %s: %v", next.Key(), err)
		}
		b.cfg.Log.Info("fenced a node by address: its attachments are suppressed", "subject", next.Key())
	}
	return b.enforce(ctx, routeKeys(fenced...))
}

// Unfence lifts the subject's fence for new holders; fenced and
// suppressed attachments stay so.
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
	return &networkruntimev1alpha1.UnfenceResponse{}, nil
}
