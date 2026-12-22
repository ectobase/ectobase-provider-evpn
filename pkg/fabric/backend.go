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
// good, and, with host_addresses, records an address fence of each in the
// fenced subject: while one stands for a node, no attachment on it is
// originated (hosts never originate, so this cuts a lost host off), and a
// Commit there is held. An address fence ends once its subject was
// unfenced and recovered elsewhere, once a fenced subject's later epoch is
// committed on the node (the host lives), or Config.AddressFenceDuration
// after its first Fence.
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
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ectobase/ectobase/eri/capability"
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
	// Connected reports whether a route reflector takes what it originates.
	Connected(ctx context.Context) (bool, error)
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

	// mu serializes every call: it guards x, stale, unreadable, hosts, the
	// store and the originator.
	mu sync.Mutex
	// x holds the subjects and what they originate.
	x *index
	// stale are the keys of subjects to read again before their next use: a
	// write of theirs failed.
	stale map[string]bool
	// unreadable are the FabricSubjects the last read of them could not
	// decode, by object name: the address fences they hold are unknown.
	unreadable []string
	// hosts are the hosts of the last AssessHosts, by UID, with their
	// addresses in canonical form (checkHost).
	hosts map[string][]string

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
		cfg:     cfg,
		x:       newIndex(),
		stale:   map[string]bool{},
		deposed: make(chan struct{}),
		identity: identity.Server{
			Services: []string{networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName},
			// A Fence's host addresses cut the lost host off (Fence): core
			// recovers no Machine of a class that needs it without this.
			Capabilities: map[string]string{capability.AddressFencing: "true"},
		},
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
	b.x, b.stale, b.unreadable = x, stale, objectNames(err)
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
		b.unreadable = objectNames(err)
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
		var changed []string
		if !same(cur, next) && (known || !next.empty()) {
			if changed, err = b.store(ctx, next); err != nil {
				if attempt == 0 && errors.Is(err, ErrConflict) && b.refresh(ctx, key) == nil {
					continue
				}
				_ = b.refresh(ctx, key)
				return status.Errorf(codes.Unavailable, "storing subject %s: %v", key, err)
			}
		}
		return b.enforce(ctx, append(keysOf(cur, next), changed...))
	}
}

// store stores s and keeps it, and returns the keys of the routes whose
// desired state may have changed (index.set). A failed write may have
// taken effect, or lost to someone else's: the subject is stale until read
// again (refresh). Called with mu held.
func (b *Backend) store(ctx context.Context, s *Subject) ([]string, error) {
	stored, err := b.cfg.Store.Put(ctx, s)
	if err != nil {
		b.stale[s.Key()] = true
		b.failed(err)
		return nil, err
	}
	return b.x.set(s.Key(), stored), nil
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

// Commit originates an attachment: its MAC/IP route from the VTEP its
// host's agent plumbed it on, with that MAC (the binding), and the context's
// VNI and IP, at its epoch.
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
	binding, err := evpncontext.DecodeBinding(req.GetBinding())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	gctx, err := evpncontext.Decode(req.GetContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if binding.MAC != gctx.MAC {
		return nil, status.Errorf(codes.InvalidArgument, "the binding has mac %s, and the grant's context %s", binding.MAC, gctx.MAC)
	}
	if req.GetEpoch() > math.MaxUint32 {
		return nil, status.Errorf(codes.InvalidArgument, "epoch %d does not fit the MAC Mobility sequence number", req.GetEpoch())
	}
	want := evpnv1alpha1.FabricAttachment{ID: id, Epoch: req.GetEpoch(), Node: binding.VTEP.String(), MAC: binding.MAC, IP: gctx.IP, VNI: int32(gctx.VNI), Context: req.GetContext()}
	alive := false
	host := req.GetHost()
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		if a, ok := s.Attachments[id]; ok && a.Fenced {
			return eristatus.Fenced("attachment %s at epoch %d was fenced", id, a.Epoch)
		}
		if err := t.Acquire(s.Key(), id, req.GetEpoch(), mode); err != nil {
			return err
		}
		// On a node an address fence cuts off, the Commit is accepted and
		// held: not originated until the node's last fence ends (FENCED
		// would hold the grant for good; Unavailable would leave it to core's
		// backoff). One above the subject's own fenced epoch of that node
		// was bound by that host's computelet after the Fence: the host lives,
		// and every address fence of the node ends (alive).
		if f, ok := s.AddressFences[want.Node]; ok && want.Epoch > f.UpTo && b.x.cutOff(want.Node) {
			alive = true
		}
		if a, ok := s.Attachments[id]; ok {
			if a.Epoch != want.Epoch || a.Node != want.Node || a.MAC != want.MAC || string(a.Context) != string(want.Context) {
				return eristatus.Conflict("attachment %s is already committed with a different epoch, binding or context", id)
			}
			liftRecovered(s)
			return nil
		}
		if err := b.checkHost(host, want.Node); err != nil {
			return err
		}
		if other := b.macUser(s.Key(), want); other != "" {
			return eristatus.Conflict("%s: mac %s is in use on VNI %d by another interface (subject %s): give this interface another mac", MACInUse, want.MAC, want.VNI, other)
		}
		s.Attachments[id] = want
		liftRecovered(s)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if alive {
		if err := b.endNode(ctx, want.Node, machineID+"/"+iface); err != nil {
			return nil, err
		}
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
// routes, and, with host_addresses, records an address fence of each in
// the subject: while one stands, every attachment on that node, of every
// subject, is cut off: not originated (a Commit there is accepted and
// held). Hosts never originate, so this cuts a lost host off. It costs the fenced
// subject's one write, whatever the number of attachments on the node, and
// a repeated Fence writes nothing and keeps the fence's start time. The
// address fence ends once the subject, unfenced, has a live attachment
// above the fenced epoch (it recovered), or Config.AddressFenceDuration
// after it began. Every address fence of a node ends once a fenced
// subject commits a later epoch on that node: the host lives. An ended
// fence is kept: the same Fence repeated does not cut the node off again.
//
// An OK with host_addresses says that the lost host is cut off. So when the
// subject was committed on nodes and none of them is among the addresses,
// the Fence does all of the above and fails (missed): core shows the
// message, retries, and does not recover the Machine meanwhile. Nor is it OK
// while no route reflector is connected: the withdrawals reach no host.
func (b *Backend) Fence(ctx context.Context, req *networkruntimev1alpha1.FenceRequest) (*networkruntimev1alpha1.FenceResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	nodes := canonical(req.GetHostAddresses())
	upTo := req.GetUpToEpoch()
	var missed error
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		if err := t.Fence(s.Key(), upTo); err != nil {
			return err
		}
		// Revoked for good: an Unfence lowers the watermark, and must not
		// bring them back.
		for id, a := range s.Attachments {
			if a.Epoch <= upTo && !a.Released && !a.Fenced {
				a.Fenced = true
				s.Attachments[id] = a
			}
		}
		if len(req.GetHostAddresses()) > 0 {
			missed = missedBy(s, upTo, nodes, req.GetHostAddresses())
		}
		for n := range nodes {
			f, ok := s.AddressFences[n]
			switch {
			case ok && f.Ended && upTo <= f.UpTo:
				continue // that fence ended: repeated, it cuts nothing off again
			case !ok || f.Ended:
				f = evpnv1alpha1.FabricAddressFence{Node: n, Since: metav1.NewTime(b.cfg.Now().UTC().Truncate(time.Second))}
			}
			f.UpTo, f.Unfenced = max(f.UpTo, upTo), false
			if s.AddressFences == nil {
				s.AddressFences = map[string]evpnv1alpha1.FabricAddressFence{}
			}
			s.AddressFences[n] = f
		}
		return nil
	})
	if err == nil {
		err = missed
	}
	if err != nil {
		return nil, err
	}
	switch connected, err := b.cfg.Originator.Connected(ctx); {
	case err != nil:
		return nil, status.Errorf(codes.Unavailable, "the fence is recorded; reading the speaker's sessions: %v", err)
	case !connected:
		return nil, status.Error(codes.Unavailable, "the fence is recorded, but no route reflector is connected to take the withdrawals")
	}
	return &networkruntimev1alpha1.FenceResponse{}, nil
}

// missedBy is the error of a Fence whose host addresses (nodes, as given
// addrs) cut off none of the nodes the fenced subject may still run on: its
// attachments at or below upTo that are neither withdrawn nor on a node an
// earlier Fence of the subject cut off. The lost host then has a VTEP the
// Fence does not name. One node among them is enough: a Fence also covers
// the targets of failed migrations, on hosts that live. Nil too when there
// is no such attachment: no route of the subject says where it ran.
func missedBy(s *Subject, upTo int64, nodes map[string]bool, addrs []string) error {
	if len(nodes) == 0 {
		return status.Errorf(codes.InvalidArgument, "the lost host is not cut off: none of its addresses (%s) is an IP address", strings.Join(addrs, ", "))
	}
	var vteps []string
	for _, a := range s.Attachments {
		if f, ok := s.AddressFences[a.Node]; a.Epoch > upTo || a.Released || ok && !nodes[a.Node] && a.Epoch <= f.UpTo {
			continue
		}
		if nodes[a.Node] {
			return nil
		}
		vteps = append(vteps, a.Node)
	}
	if len(vteps) == 0 {
		return nil
	}
	slices.Sort(vteps)
	return eristatus.Conflict("the lost host is not cut off: its addresses (%s) do not include the VTEP address its interface was committed on (%s): the computelet's --storage-address must list the VTEP address",
		strings.Join(addrs, ", "), strings.Join(slices.Compact(vteps), ", "))
}

// liftRecovered ends the subject's unfenced address fences once it has a
// live attachment above the fenced epoch: it recovered (or migrated) past
// it, on another host. An Unfence alone does not end them: core also
// unfences when the Fence goes because its Machine was deleted, and then
// the lost host is no less lost.
func liftRecovered(s *Subject) {
	for n, f := range s.AddressFences {
		if !f.Unfenced || f.Ended {
			continue
		}
		for _, a := range s.Attachments {
			if a.Epoch > f.UpTo && !a.Released && !a.Fenced {
				f.Ended = true
				s.AddressFences[n] = f
				break
			}
		}
	}
}

// Unfence lifts the subject's fence for new holders, and its address
// fences once it recovered (liftRecovered: now, or at the Commit of its
// next epoch). Its fenced attachments stay so.
func (b *Backend) Unfence(ctx context.Context, req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	err = b.mutate(ctx, machineID, iface, func(t *subject.Tracker, s *Subject) error {
		t.Unfence(s.Key())
		for n, f := range s.AddressFences {
			f.Unfenced = true
			s.AddressFences[n] = f
		}
		liftRecovered(s)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.UnfenceResponse{}, nil
}

// expire ends every address fence older than Config.AddressFenceDuration:
// one write per subject that has one. Called with mu held.
func (b *Backend) expire(ctx context.Context) error {
	now := b.cfg.Now()
	var errs []error
	var keys []string
	for _, k := range b.x.fencers() {
		cur := b.x.subjects[k]
		if cur == nil || b.stale[k] {
			continue
		}
		next := cur.clone()
		for n, f := range next.AddressFences {
			if !f.Ended && !now.Before(f.Since.Add(b.cfg.AddressFenceDuration)) {
				f.Ended = true
				next.AddressFences[n] = f
				b.cfg.Log.Info("an address fence expired", "subject", k, "node", n, "since", f.Since.Time)
			}
		}
		if same(cur, next) {
			continue
		}
		changed, err := b.store(ctx, next)
		if err != nil {
			_ = b.refresh(ctx, k)
			errs = append(errs, fmt.Errorf("storing subject %s: %w", k, err))
			continue
		}
		keys = append(keys, changed...)
	}
	if err := b.enforce(ctx, keys); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// collectable reports whether s holds nothing live: every attachment is
// withdrawn, and no address fence of it stands.
func collectable(s *Subject) bool {
	for _, f := range s.AddressFences {
		if !f.Ended {
			return false // it cuts a lost host off until it ends
		}
	}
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

// endNode ends every address fence of node: a Commit of subject evidence
// above its own fenced epoch there showed the host alive (its computelet
// bound the new epoch after the Fence). That subject's own fence ends
// last, so a failed write leaves the evidence for the retried Commit.
// One write per subject with a standing fence of the node.
func (b *Backend) endNode(ctx context.Context, node, evidence string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	keys := slices.Sorted(maps.Keys(b.x.fenced[node]))
	keys = append(slices.DeleteFunc(keys, func(k string) bool { return k == evidence }), evidence)
	var changed []string
	for _, k := range keys {
		cur := b.x.subjects[k]
		if cur == nil {
			continue
		}
		f, ok := cur.AddressFences[node]
		if !ok || f.Ended {
			continue
		}
		next := cur.clone()
		f.Ended = true
		next.AddressFences[node] = f
		c, err := b.store(ctx, next)
		if err != nil {
			_ = b.refresh(ctx, k)
			return status.Errorf(codes.Unavailable, "ending the address fence of %s by subject %s: %v", node, k, err)
		}
		changed = append(changed, c...)
	}
	b.cfg.Log.Info("a host cut off by an address fence is alive: a fenced Machine's next epoch was committed there; its address fences ended", "node", node, "subject", evidence)
	return b.enforce(ctx, changed)
}
