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
// first committed on the node (the host lives; the Commit repeated tells
// nothing), or Config.AddressFenceDuration after the last Fence that covered a
// later epoch.
//
// Central may delegate a subject to a cell (Delegate), whose Commits,
// Withdraws and Fences the backend then takes for that range of epochs, and
// central's no more. Who may call is judged from the subject's record alone
// (eri/subject.Record), which is stored in the FabricSubject in one write with
// everything else of it. So a FabricSubject with a delegation is kept for good,
// and bounded (compact, bounded).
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
	// Delegation lets central delegate subjects to cells, and says so
	// (eri.ectobase.dev/delegation). Without it Delegate is Unimplemented; a
	// delegation on record is judged all the same.
	Delegation bool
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
	// hosts are the hosts of each caller's last AssessHosts, by its cell_uid
	// ("": central): one's never stand for another's (checkHost).
	hosts map[string]hostTable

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
		hosts:   map[string]hostTable{},
		deposed: make(chan struct{}),
		identity: identity.Server{
			Services: []string{networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName},
			// A Fence's host addresses cut the lost host off (Fence): core
			// recovers no Machine of a class that needs it without this.
			Capabilities: map[string]string{capability.AddressFencing: "true"},
		},
	}
	if cfg.Delegation {
		b.identity.Capabilities[capability.Delegation] = "true"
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
//
// Every GCInterval it deletes the subjects of gone Machines, beside the
// resync: to ask which Machines there are takes as long as central likes.
func (b *Backend) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { every(ctx, b.cfg.GCInterval, b.collect) })
	every(ctx, b.cfg.ResyncInterval, b.resync)
}

// every runs fn each interval until ctx is done.
func every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn(ctx)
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

// caller is whose call a verb serves: a cell's (core.DelegationRef) or
// central's (nil).
type caller struct{ ref *corev1alpha1.DelegationRef }

func (c caller) cell() bool { return c.ref != nil }

// unavailable is the answer to a call that the store or the speaker failed.
// Their errors may name what is another cell's, a route on the same host say,
// so a cell gets what alone, and the log the rest.
func (b *Backend) unavailable(c caller, what string, err error) error {
	if !c.cell() {
		return status.Errorf(codes.Unavailable, "%s: %v", what, err)
	}
	b.cfg.Log.Error("a cell's call failed", "cell", c.ref.GetCellUid(), "what", what, "error", err)
	return status.Error(codes.Unavailable, what)
}

// mutate runs fn on a copy of the subject (a new one if unknown) and its
// record (eri/subject: every verb's request goes to it first, before fn
// changes anything); if fn changed either, it stores the copy and keeps it.
// Changed or not, the speaker must then hold the subject's routes (enforce),
// so a retried verb whose routes did not go out the first time is not OK.
// fn's error is returned as is, and changes nothing. limit bounds what a
// cell's call may add to the subject (bounded); 0: nothing does. before, if any,
// runs when nothing but the subject's own write is left: its error is returned,
// and the subject stays as it was.
//
// The backend's copy of a subject can be stale: a write whose outcome it
// never learnt (a timeout after the commit), or someone else's (another
// leader's). A failed write reads the subject again (refresh); a conflict
// applies fn once more, to the subject as stored.
func (b *Backend) mutate(ctx context.Context, c caller, machineID, iface string, limit int, fn func(*subject.Record, *Subject) error, before ...func() error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	key := machineID + "/" + iface
	if b.stale[key] {
		if err := b.refresh(ctx, key); err != nil {
			return b.unavailable(c, "reading subject "+key, err)
		}
	}
	for attempt := 0; ; attempt++ {
		cur, known := b.x.subjects[key]
		if !known {
			cur = &Subject{MachineID: machineID, Interface: iface}
		}
		next := cur.clone()
		rec, err := next.record()
		if err != nil {
			return status.Errorf(codes.Internal, "subject %s: %v", key, err)
		}
		if err := fn(rec, next); err != nil {
			return err
		}
		next.Tracker = rec.State()
		if !same(cur, next) {
			b.compact(cur, next)
		}
		var changed []string
		if !same(cur, next) && (known || !next.empty()) {
			if c.cell() && limit > 0 {
				if err := bounded(cur, next, limit); err != nil {
					return err
				}
			}
			for _, f := range before {
				if err := f(); err != nil {
					return err
				}
			}
			if changed, err = b.store(ctx, next); err != nil {
				if attempt == 0 && errors.Is(err, ErrConflict) && b.refresh(ctx, key) == nil {
					continue
				}
				_ = b.refresh(ctx, key)
				return b.unavailable(c, "storing subject "+key, err)
			}
		}
		return b.enforce(ctx, c, append(keysOf(cur, next), changed...))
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
func (b *Backend) enforce(ctx context.Context, c caller, keys []string) error {
	if b.holds(keys) {
		return nil
	}
	err := b.update(ctx, keys)
	if b.holds(keys) {
		return nil
	}
	return b.unavailable(c, "the fabric's speaker does not hold the routes", err)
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

// Delegate gives a cell a range of the subject's epochs: recorded with the
// subject's epochs, before it is answered.
func (b *Backend) Delegate(ctx context.Context, req *networkruntimev1alpha1.DelegateRequest) (*networkruntimev1alpha1.DelegateResponse, error) {
	if !b.cfg.Delegation {
		return b.UnimplementedNetworkRuntimeServer.Delegate(ctx, req)
	}
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	if err := subject.ValidateDelegation(req.GetDelegation(), math.MaxUint32); err != nil {
		return nil, err
	}
	err = b.mutate(ctx, caller{}, machineID, iface, 0, func(rec *subject.Record, _ *Subject) error {
		return rec.Delegate(req.GetDelegation())
	})
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.DelegateResponse{}, nil
}

// attachmentOf is what req commits.
func attachmentOf(req *networkruntimev1alpha1.CommitRequest) (evpnv1alpha1.FabricAttachment, error) {
	var none evpnv1alpha1.FabricAttachment
	binding, err := evpncontext.DecodeBinding(req.GetBinding())
	if err != nil {
		return none, status.Error(codes.InvalidArgument, err.Error())
	}
	gctx, err := evpncontext.Decode(req.GetContext())
	if err != nil {
		return none, status.Error(codes.InvalidArgument, err.Error())
	}
	if binding.MAC != gctx.MAC {
		return none, status.Errorf(codes.InvalidArgument, "the binding has mac %s, and the grant's context %s", binding.MAC, gctx.MAC)
	}
	if req.GetEpoch() > math.MaxUint32 {
		return none, status.Errorf(codes.InvalidArgument, "epoch %d does not fit the MAC Mobility sequence number", req.GetEpoch())
	}
	return evpnv1alpha1.FabricAttachment{ID: req.GetAttachmentId(), Epoch: req.GetEpoch(), Node: binding.VTEP.String(), MAC: binding.MAC,
		IP: gctx.IP, VNI: int32(gctx.VNI), Context: req.GetContext()}, nil
}

// Commit originates an attachment: its MAC/IP route from the VTEP its
// host's agent plumbed it on, with that MAC (the binding), and the context's
// VNI and IP, at its epoch. A cell's is held against the hosts that were
// assessed for that cell (checkHost).
func (b *Backend) Commit(ctx context.Context, req *networkruntimev1alpha1.CommitRequest) (*networkruntimev1alpha1.CommitResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	id := req.GetAttachmentId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "Commit needs an attachment_id")
	}
	want, invalid := attachmentOf(req)
	c, host := caller{req.GetDelegation()}, req.GetHost()
	if invalid == nil && c.cell() && (host.GetName() == "" || host.GetUid() == "") {
		invalid = status.Error(codes.InvalidArgument, "a cell's Commit names its host: a name and a UID")
	}
	alive := false
	err = b.mutate(ctx, c, machineID, iface, maxCellCommit, func(rec *subject.Record, s *Subject) error {
		alive = false
		// Whose call it is goes before what is wrong with it.
		if err := rec.CheckDelegation(req); err != nil {
			return err
		}
		if invalid != nil {
			return invalid
		}
		if a, ok := s.Attachments[id]; ok && a.Fenced {
			return eristatus.Fenced("attachment %s at epoch %d was fenced", id, a.Epoch)
		}
		if err := rec.Acquire(req); err != nil {
			return err
		}
		if a, ok := s.Attachments[id]; ok {
			if a.Epoch != want.Epoch || a.Node != want.Node || a.MAC != want.MAC || string(a.Context) != string(want.Context) {
				return eristatus.Conflict("attachment %s is already committed with a different epoch, binding or context", id)
			}
			liftRecovered(s)
			return nil
		}
		if err := b.checkHost(c, host, want.Node); err != nil {
			return err
		}
		if other := b.macUser(s.Key(), want); other != "" {
			if c.cell() {
				return eristatus.Conflict("%s: mac %s is in use on VNI %d by another interface", MACInUse, want.MAC, want.VNI)
			}
			return eristatus.Conflict("%s: mac %s is in use on VNI %d by another interface (subject %s): give this interface another mac", MACInUse, want.MAC, want.VNI, other)
		}
		s.Attachments[id] = want
		// On a node an address fence cuts off, the Commit is accepted and
		// held: not originated until the node's last fence ends (FENCED
		// would hold the grant for good; Unavailable would leave it to core's
		// backoff). One above the subject's own fenced epoch of that node
		// was bound by that host's computelet after the Fence: the host lives,
		// and every address fence of the node ends (alive). Only its first
		// Commit says so: repeated, as every resync does, it tells nothing of
		// the host since. That it is this host's node is known only of a host
		// that was named, and checked above: others' fences end with it.
		if upTo, ok := s.fencedAt(want.Node); ok && want.Epoch > upTo && b.x.cutOff(want.Node) && host.GetUid() != "" {
			alive = true
			endFencesOf(s, want.Node)
		}
		liftRecovered(s)
		return nil
	}, func() error {
		// Before the Commit is stored: one that failed here is not yet known,
		// and tells the same when it is repeated.
		if !alive {
			return nil
		}
		return b.endNode(ctx, c, want.Node, machineID+"/"+iface)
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
// never fails, except when the state cannot be stored, or when the record
// refuses it: a cell's of what is not its own, or central's of a cell's.
//
// With ends_delegation it is central's release of a whole delegated range: a
// Fence of it too. So it is OK only with a route reflector connected, as Fence.
func (b *Backend) Withdraw(ctx context.Context, req *networkruntimev1alpha1.WithdrawRequest) (*networkruntimev1alpha1.WithdrawResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		if req.GetDelegation() != nil || req.GetEndsDelegation() != nil {
			return nil, err // an OK would say that nothing holds the subject
		}
		return &networkruntimev1alpha1.WithdrawResponse{}, nil
	}
	err = b.mutate(ctx, caller{req.GetDelegation()}, machineID, iface, maxCellEnd, func(rec *subject.Record, s *Subject) error {
		released, err := rec.Release(req)
		if err != nil {
			return err
		}
		for _, id := range released {
			if a, ok := s.Attachments[id]; ok {
				a.Released = true
				s.Attachments[id] = a
			}
		}
		return nil
	})
	if err == nil && req.GetEndsDelegation() != nil {
		err = b.withdrawalsReach(ctx, caller{})
	}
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
	err = b.mutate(ctx, caller{req.GetDelegation()}, machineID, iface, 0, func(rec *subject.Record, s *Subject) error {
		if err := rec.CheckDelegation(req); err != nil {
			return err
		}
		a, ok := s.Attachments[id]
		if !ok {
			return status.Errorf(codes.NotFound, "attachment %s of subject %s is unknown", id, s.Key())
		}
		if a.Epoch != req.GetEpoch() {
			return eristatus.Conflict("attachment %s is committed at epoch %d, not %d", id, a.Epoch, req.GetEpoch())
		}
		return rec.Promote(req)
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
// a repeated Fence writes nothing and keeps the fence's start time; one of a
// later epoch starts it anew. The
// address fence ends once the subject, unfenced, has a live attachment
// above the fenced epoch (it recovered), or Config.AddressFenceDuration
// after it began. Every address fence of a node ends once a fenced
// subject first commits a later epoch on that node: the host lives. An ended
// fence is kept: the same Fence repeated does not cut the node off again.
//
// When the subject was committed on nodes and none of them is among the
// addresses, the Fence does all of the above and says in host_not_cut_off
// that the lost host is not cut off, and why (missedBy): whether that holds
// up a recovery is core's to decide. It is not OK while no route reflector
// is connected: the withdrawals reach no host.
//
// A Fence the record refuses, or that fences nothing (a cell's below its
// delegation), does nothing with the addresses either.
func (b *Backend) Fence(ctx context.Context, req *networkruntimev1alpha1.FenceRequest) (*networkruntimev1alpha1.FenceResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	upTo, c := req.GetUpToEpoch(), caller{req.GetDelegation()}
	var missed string
	var fenced bool
	limit := maxCellEnd
	if len(req.GetHostAddresses()) == 0 {
		limit = 0
	}
	err = b.mutate(ctx, c, machineID, iface, limit, func(rec *subject.Record, s *Subject) error {
		var err error
		if fenced, err = rec.Fence(req); err != nil || !fenced {
			return err
		}
		revoke(s, upTo)
		// What a cell's Fence is about, and may end again, is above the base
		// epoch of its delegation.
		var base int64
		if c.cell() {
			base = rec.State().Delegation.BaseEpoch
		}
		var nodes map[string]bool
		if nodes, missed, err = fenceNodes(s, req.GetHostAddresses(), c.ref); err != nil {
			return err
		}
		if missed == "" && len(req.GetHostAddresses()) > 0 {
			missed = missedBy(s, base, upTo, nodes, req.GetHostAddresses())
		}
		for n := range nodes {
			k := fenceKey{n, base}
			f, ok := s.AddressFences[k]
			switch {
			case ok && f.Ended && upTo <= f.UpTo:
				continue // that fence ended: repeated, it cuts nothing off again
			case !ok || upTo > f.UpTo:
				f = evpnv1alpha1.FabricAddressFence{Node: n, BaseEpoch: base, UpTo: upTo, Since: metav1.NewTime(b.cfg.Now().UTC().Truncate(time.Second))}
			}
			f.Unfenced = false
			if s.AddressFences == nil {
				s.AddressFences = map[fenceKey]evpnv1alpha1.FabricAddressFence{}
			}
			s.AddressFences[k] = f
		}
		return nil
	})
	if err == nil && fenced {
		err = b.withdrawalsReach(ctx, c)
	}
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.FenceResponse{HostNotCutOff: missed}, nil
}

// revoke marks the attachments of s up to upTo that are not released as
// fenced, for good.
func revoke(s *Subject, upTo int64) {
	for id, a := range s.Attachments {
		if a.Epoch <= upTo && !a.Released && !a.Fenced {
			a.Fenced = true
			s.Attachments[id] = a
		}
	}
}

// withdrawalsReach refuses to call a Fence done while no route reflector is
// connected: the hosts still have the routes.
func (b *Backend) withdrawalsReach(ctx context.Context, c caller) error {
	switch connected, err := b.cfg.Originator.Connected(ctx); {
	case err != nil:
		return b.unavailable(c, "the fence is recorded; reading the speaker's sessions", err)
	case !connected:
		return status.Error(codes.Unavailable, "the fence is recorded, but no route reflector is connected to take the withdrawals")
	}
	return nil
}

// missedBy says why a Fence with the host addresses addrs (nodes: those that
// are IP addresses) does not cut the lost host off: none is a node the
// fenced subject may still run on, which are those of its attachments above
// base and up to upTo that are neither withdrawn nor on a node an earlier Fence
// of the subject cut off. The lost host then has a VTEP the Fence does not name. One
// node among them is enough: a Fence also covers the targets of failed
// migrations, on hosts that live. Empty: it does cut the host off, or there
// is no such attachment, and no route of the subject says where it ran.
func missedBy(s *Subject, base, upTo int64, nodes map[string]bool, addrs []string) string {
	if len(nodes) == 0 {
		return fmt.Sprintf("none of the lost host's addresses (%s) is an IP address", strings.Join(addrs, ", "))
	}
	var vteps []string
	for _, a := range s.Attachments {
		if cut, ok := s.fencedAt(a.Node); a.Epoch <= base || a.Epoch > upTo || a.Released || ok && !nodes[a.Node] && a.Epoch <= cut {
			continue
		}
		if nodes[a.Node] {
			return ""
		}
		vteps = append(vteps, a.Node)
	}
	if len(vteps) == 0 {
		return ""
	}
	slices.Sort(vteps)
	return fmt.Sprintf("the lost host's addresses (%s) do not include the VTEP address its interface was committed on (%s): the computelet's --storage-address must list the VTEP address",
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

// Unfence ends the subject's address fences once it recovered
// (liftRecovered: now, or at the Commit of its next epoch): for central every
// one, for a cell those its own Fences set. What was fenced stays so.
func (b *Backend) Unfence(ctx context.Context, req *networkruntimev1alpha1.UnfenceRequest) (*networkruntimev1alpha1.UnfenceResponse, error) {
	machineID, iface, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	err = b.mutate(ctx, caller{req.GetDelegation()}, machineID, iface, 0, func(rec *subject.Record, s *Subject) error {
		above, err := rec.Unfence(req)
		if err != nil {
			return err
		}
		for k, f := range s.AddressFences {
			if f.UpTo > above {
				f.Unfenced = true
				s.AddressFences[k] = f
			}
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
		for fk, f := range next.AddressFences {
			if !f.Ended && !now.Before(f.Since.Add(b.cfg.AddressFenceDuration)) {
				f.Ended = true
				next.AddressFences[fk] = f
				b.cfg.Log.Info("an address fence expired", "subject", k, "node", f.Node, "since", f.Since.Time)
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
	if err := b.enforce(ctx, caller{}, keys); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// collectable reports whether s holds nothing live: every attachment is
// withdrawn, and no address fence of it stands. One that was ever delegated
// never is: without its record a cell's late call, or a repeated Delegate,
// would find a subject nobody fenced.
func collectable(s *Subject) bool {
	if s.delegation() != nil {
		return false
	}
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

// endFencesOf ends the address fences of node that s holds.
func endFencesOf(s *Subject, node string) {
	for k, f := range s.AddressFences {
		if k.node == node {
			f.Ended = true
			s.AddressFences[k] = f
		}
	}
}

// endNode ends the address fences of node that other subjects than evidence
// hold: evidence's first Commit of an epoch above its own fenced one there
// showed the host alive (its computelet bound the epoch after the Fence). Its
// own end in the write that records that Commit, which comes last, so a write
// that failed here leaves the evidence for the retried Commit. One write per
// subject with a standing fence of the node. Called with mu held.
func (b *Backend) endNode(ctx context.Context, c caller, node, evidence string) error {
	var changed []string
	for _, k := range slices.Sorted(maps.Keys(b.x.fenced[node])) {
		cur := b.x.subjects[k]
		if cur == nil || k == evidence {
			continue
		}
		next := cur.clone()
		endFencesOf(next, node)
		if same(cur, next) {
			continue
		}
		keys, err := b.store(ctx, next)
		if err != nil {
			_ = b.refresh(ctx, k)
			return b.unavailable(c, "ending the address fences of "+node, fmt.Errorf("subject %s: %w", k, err))
		}
		changed = append(changed, keys...)
	}
	b.cfg.Log.Info("a host cut off by an address fence is alive: a fenced Machine's next epoch was committed there; its address fences ended", "node", node, "subject", evidence)
	return b.enforce(ctx, c, changed)
}
