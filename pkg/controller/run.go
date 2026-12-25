// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package controller is the evpn provider's central component
// (ectobase-evpn-controller): on the leader only, the fabric speaker, the
// NetworkRuntime backend served in-process over a unix socket, core's
// networkprovider with this provider's hooks, and the Network controller.
// One leader election covers all of them, so the networkprovider always
// talks to a backend whose speaker runs.
//
// It reaches three kinds of API servers:
//   - the state API (Options.StateConfig) holds what the backend is without:
//     the FabricSubjects, the FabricEpoch and the leader-election Lease.
//     Without it nobody leads;
//   - central (Options.Config) has the grants, Fences, Networks and claims.
//     While it is away the Network controller and the networkprovider wait and
//     start again, and the rest goes on: the speaker keeps the fabric;
//   - each cell's, which central names (Options.Cells), has the grants and Fences of its own
//     executions. One being away changes nothing for another.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-evpn/internal/version"
	"github.com/ectobase/ectobase-provider-evpn/pkg/fabric"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// Defaults.
const (
	// DefaultPlugin is the network plugin served: the provider name every
	// evpn endpoint reports, which the agents advertise to core's computelet.
	DefaultPlugin          = version.Provider
	DefaultFabric          = "default"
	DefaultNamespace       = "ectobase-evpn-system"
	DefaultFabricMTU       = 1500
	DefaultRuntimeEndpoint = "unix:///run/ectobase/evpn-runtime.sock"
	// The backend speaker's timers (seconds). A lost leader's routes stay at
	// the reflectors for at most the hold time (when its host dies; a
	// process exit closes the sessions at once) and then the
	// graceful-restart time: about the leader-election lease duration (15 s)
	// and a new leader's start.
	DefaultGracefulRestartTime = 30
	DefaultHoldTime            = 9
	DefaultKeepalive           = 3
)

// Options configure the controller.
type Options struct {
	// Config reaches central. Required.
	Config *rest.Config
	// StateConfig reaches the API server that holds, in Namespace, the
	// FabricSubjects, the FabricEpoch and the leader-election Lease. Default:
	// Config. A cell's recovery needs it, the cell's own API and a route
	// reflector, and nothing else.
	StateConfig *rest.Config
	// Cells says how the cells are found and reached that are served directly, also
	// while central is away (networkprovider.Options.Cells). Without a
	// CertificateDir none is. They need EnableDelegation.
	Cells providercell.Config
	// EnableDelegation lets central delegate subjects to cells
	// (fabric.Config.Delegation).
	EnableDelegation bool
	// Plugin is the network plugin served: the plugin of the network
	// classes whose interfaces evpn realizes (the grants'
	// runtime.ectobase.dev/provider label and Fence enforcer name). Default
	// DefaultPlugin.
	Plugin string
	// ProviderLeaseNamespace is where the networkprovider renews its
	// provider Lease (network-plugin.<Plugin>): the core controller
	// manager's --provider-lease-namespace. Default
	// runtimev1alpha1.DefaultProviderLeaseNamespace.
	ProviderLeaseNamespace string
	// Fabric is the evpn.ectobase.dev/fabric label value of the pools
	// whose hosts run the agent. Default DefaultFabric.
	Fabric string
	// VNIs is the range Networks get their VNI from. Required, within
	// 1..evpncontext.MaxVNI.
	VNIs VNIRange
	// FabricMTU is the underlay's MTU. Default DefaultFabricMTU.
	FabricMTU int32
	// Namespace holds the FabricSubjects, the FabricEpoch and the
	// leader-election Lease, in the state API.
	// Default DefaultNamespace.
	Namespace string
	// Speaker configures the backend's speaker; Restarting and OriginateOnly
	// are set, and zero timers get the defaults above. RouterID, LocalAddress
	// and RRs are required.
	Speaker speaker.Config
	// RuntimeEndpoint is where the backend is served, for the
	// networkprovider. Default DefaultRuntimeEndpoint.
	RuntimeEndpoint string
	// ResyncInterval of the networkprovider and the backend. Default 10 s.
	ResyncInterval time.Duration
	// CollectInterval is how often a Network with leases without grants
	// looks at their Machines again, and how often the backend deletes the
	// FabricSubjects of gone Machines. Default DefaultCollectInterval.
	CollectInterval time.Duration
	// LeaseDuration is how long the leader-election Lease holds without a
	// renewal. Default LeaseDuration (tests: shorter).
	LeaseDuration time.Duration
	// DisableLeaderElection turns leader election off (tests).
	DisableLeaderElection bool
	// MetricsBindAddress; "0" or empty disables metrics.
	MetricsBindAddress string
	// HealthProbeBindAddress serves the liveness (/healthz) and readiness
	// (/readyz) probes; "0" or empty disables them.
	HealthProbeBindAddress string
	Log                    *slog.Logger
}

func (o *Options) complete() error {
	if o.Config == nil || o.Speaker.RouterID == "" || o.Speaker.LocalAddress == "" || len(o.Speaker.RRs) == 0 || o.VNIs.First == 0 {
		return errors.New("controller: Config, Speaker.RouterID, Speaker.LocalAddress (the reflectors' --originator), Speaker.RRs and VNIs are required")
	}
	if o.VNIs.First < 1 || o.VNIs.Last < o.VNIs.First || o.VNIs.Last > 65535 {
		return fmt.Errorf("controller: VNI range %d-%d is not within 1-65535", o.VNIs.First, o.VNIs.Last)
	}
	if o.Plugin == "" {
		o.Plugin = DefaultPlugin
	}
	if o.ProviderLeaseNamespace == "" {
		o.ProviderLeaseNamespace = runtimev1alpha1.DefaultProviderLeaseNamespace
	}
	if o.Fabric == "" {
		o.Fabric = DefaultFabric
	}
	if o.FabricMTU == 0 {
		o.FabricMTU = DefaultFabricMTU
	}
	if o.Namespace == "" {
		o.Namespace = DefaultNamespace
	}
	if o.RuntimeEndpoint == "" {
		o.RuntimeEndpoint = DefaultRuntimeEndpoint
	}
	if !strings.HasPrefix(o.RuntimeEndpoint, "unix:///") {
		return fmt.Errorf("controller: runtime endpoint %q: want unix:///abs/path", o.RuntimeEndpoint)
	}
	if o.ResyncInterval <= 0 {
		o.ResyncInterval = 10 * time.Second
	}
	if o.CollectInterval <= 0 {
		o.CollectInterval = DefaultCollectInterval
	}
	if o.LeaseDuration <= 0 {
		o.LeaseDuration = LeaseDuration
	}
	if o.MetricsBindAddress == "" {
		o.MetricsBindAddress = "0"
	}
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	if err := o.Cells.Check(); err != nil {
		return fmt.Errorf("controller: Cells: %w", err)
	}
	o.Speaker.Restarting, o.Speaker.OriginateOnly = true, true
	if o.Speaker.GracefulRestartTime == 0 {
		o.Speaker.GracefulRestartTime = DefaultGracefulRestartTime
	}
	if o.Speaker.HoldTime == 0 {
		o.Speaker.HoldTime = DefaultHoldTime
	}
	if o.Speaker.KeepaliveInterval == 0 {
		o.Speaker.KeepaliveInterval = DefaultKeepalive
	}
	if o.Speaker.Log == nil {
		o.Speaker.Log = o.Log.With("component", "speaker")
	}
	return nil
}

// Scheme has client-go's, compute.ectobase.dev's (Machines),
// networking.ectobase.dev's (the NetworkPlugin) and evpn.ectobase.dev's types.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(networkingv1alpha1.AddToScheme(s))
	utilruntime.Must(evpnv1alpha1.AddToScheme(s))
	return s
}

// LeaderElectionID is the name of the leader-election Lease in Namespace.
const LeaderElectionID = "ectobase-evpn-controller.evpn.ectobase.dev"

// Run runs the controller until ctx is done or another replica leads after it.
// Before it returns it abandons its speaker: the BGP sessions drop without a
// NOTIFICATION, and the reflectors keep its routes for the graceful-restart time
// until the next leader originates them again. A leader that only cannot renew
// its Lease freezes instead, and campaigns again (leader.Start).
func Run(ctx context.Context, o Options) error {
	if err := o.complete(); err != nil {
		return err
	}
	ctrl.SetLogger(logr.FromSlogHandler(o.Log.Handler()))
	l := &leader{o: o, done: make(chan struct{}), ownState: o.StateConfig != nil}
	if !l.ownState {
		if o.StateConfig = o.Config; o.Cells.CertificateDir != "" {
			o.Log.Warn("the fabric's state is in central's API server: the cells recover without central's controllers and its ectobase API, but not without that API server (--state-kubeconfig)")
		}
		l.o = o
	}
	mo := ctrl.Options{
		Scheme:                 Scheme(),
		Metrics:                metricsserver.Options{BindAddress: o.MetricsBindAddress},
		HealthProbeBindAddress: o.HealthProbeBindAddress,
		// As core's networkprovider: Run may run more than once in a process
		// (tests), and its controllers' names are fixed.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	}
	if !o.DisableLeaderElection {
		lock, err := leaseLock(o)
		if err != nil {
			return err
		}
		l.lock = newRenewLock(lock, renewDeadline(o.LeaseDuration))
	}
	mgr, err := ctrl.NewManager(o.StateConfig, mo)
	if err != nil {
		return fmt.Errorf("controller: the manager: %w", err)
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("networkprovider", l.provider.ready); err != nil {
		return err
	}
	if l.central, err = client.New(o.Config, client.Options{Scheme: Scheme()}); err != nil {
		return err
	}
	if l.state, err = client.New(o.StateConfig, client.Options{Scheme: Scheme()}); err != nil {
		return err
	}
	// One Hooks for the networkprovider and the Network controller: its mutex
	// serializes a collection with the Prepares and Releases of this replica.
	l.hooks = &Hooks{Client: l.central, Reader: l.central, Fabric: o.Fabric, Machines: MachineReader{Reader: l.central}}
	if err := mgr.Add(l); err != nil {
		return err
	}
	err = mgr.Start(ctx)
	// The manager waits for its runnables only so long: wait for the leader's
	// part, so its speaker is gone when Run returns.
	if l.started.Load() {
		<-l.done
	}
	return err
}

// leaseLock is the leader-election Lease, with an identity of this
// process that renewLock compares with the Lease's holder.
func leaseLock(o Options) (resourcelock.Interface, error) {
	host, err := os.Hostname()
	if err != nil {
		return nil, err
	}
	cfg := rest.AddUserAgent(rest.CopyConfig(o.StateConfig), "leader-election")
	core, err := corev1client.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	coord, err := coordinationv1client.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return resourcelock.New(resourcelock.LeasesResourceLock, o.Namespace, LeaderElectionID, core, coord,
		resourcelock.ResourceLockConfig{Identity: host + "_" + string(uuid.NewUUID())})
}

// leader runs the fabric on the leader: speaker, backend, networkprovider,
// and the Network controller.
type leader struct {
	o Options
	// central and state read and write the two API servers, uncached.
	central, state client.Client
	// ownState: the state API was configured apart from central.
	ownState bool
	hooks    *Hooks
	// lock is the leader-election Lease; nil without leader election.
	lock *renewLock
	// provider is how the networkprovider fares, for the readiness probe.
	provider service
	// started is set when Start begins; done is closed when it returned.
	started atomic.Bool
	done    chan struct{}
	// frozen is the speaker of a leader that could not renew its Lease, which
	// had led since frozenSince. Only Start's goroutine uses them.
	frozen      *speaker.Speaker
	frozenSince time.Time
}

// NeedLeaderElection: no, it campaigns itself.
func (l *leader) NeedLeaderElection() bool { return false }

// leading reports whether this process may act as the leader: its last
// renewal of the Lease is recent enough (renewLock). Always, without
// leader election.
func (l *leader) leading() error {
	if l.lock == nil {
		return nil
	}
	return l.lock.leading()
}

// Why the leader's part ends: another replica leads after it, or it could not
// renew its Lease, and nobody is known to lead.
var (
	errDeposed = errors.New("controller: deposed")
	errFrozen  = errors.New("controller: frozen")
)

// Start campaigns for the Lease and leads, until ctx is done or it is deposed. A
// leader that cannot renew its Lease, as the API server is away, freezes: every
// verb is refused, but its speaker keeps its sessions, so that the hosts keep the
// fabric as it was. Nobody can change that state meanwhile, unless another replica
// reaches the API server: then this one lets go (superseded). Else it campaigns
// until it leads again, with a new speaker.
func (l *leader) Start(ctx context.Context) error {
	l.started.Store(true)
	defer close(l.done)
	if l.lock == nil {
		return l.lead(ctx)
	}
	defer l.letGo()
	for {
		err := l.campaign(ctx)
		if ctx.Err() != nil || l.frozen == nil {
			return err
		}
		l.o.Log.Error("not leading; the speaker keeps its sessions and routes, and this replica campaigns again", "reason", "Frozen", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(retryPeriod(l.o.LeaseDuration)):
		}
	}
}

// campaign waits for the Lease and leads with it.
func (l *leader) campaign(ctx context.Context) error {
	won, ended := make(chan struct{}), make(chan struct{})
	e, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: l.lock, Name: LeaderElectionID,
		LeaseDuration: l.o.LeaseDuration, RenewDeadline: renewDeadline(l.o.LeaseDuration), RetryPeriod: retryPeriod(l.o.LeaseDuration),
		// Nothing to do when it stops: the leader's part watches leading itself.
		Callbacks: leaderelection.LeaderCallbacks{OnStartedLeading: func(context.Context) { close(won) }, OnStoppedLeading: func() {}},
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		defer close(ended)
		e.Run(logr.NewContext(ctx, logr.FromSlogHandler(l.o.Log.Handler()).WithName("leaderelection")))
	}()
	defer func() { cancel(); <-ended }()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-won:
			return l.lead(ctx)
		case <-t.C:
			if err := l.superseded(ctx); err != nil {
				l.o.Log.Error("letting go of the sessions", "reason", "Deposed", "error", err)
				l.letGo()
				return err
			}
		}
	}
}

// superseded reports, while the speaker is frozen, that another replica leads:
// it has the Lease, or, if only this process cannot reach the API server, a
// reflector has its routes. The routes of the leader before this one do not
// count: they are gone once the reflectors' time to keep them is over.
func (l *leader) superseded(ctx context.Context) error {
	if l.frozen == nil {
		return nil
	}
	if h := l.lock.holder(); h != "" {
		return fmt.Errorf("%w: %s has the leader-election Lease", errDeposed, h)
	}
	if kept := l.o.Speaker.HoldTime + uint64(l.o.Speaker.GracefulRestartTime); time.Since(l.frozenSince) < time.Duration(kept)*time.Second {
		return nil
	}
	if others, err := l.frozen.FromOthers(ctx); err == nil && len(others) > 0 {
		return fmt.Errorf("%w: a route reflector has the routes of another controller", errDeposed)
	}
	return nil
}

// letGo abandons the frozen speaker, if there is one.
func (l *leader) letGo() {
	if l.frozen != nil {
		l.frozen.Abandon()
		l.frozen = nil
	}
}

// lead is the leader's part, until ctx is done or the process may not lead.
func (l *leader) lead(ctx context.Context) error {
	o := l.o
	if err := l.leading(); err != nil {
		return err
	}
	if l.ownState {
		if err := l.checkState(ctx); err != nil {
			return err
		}
	}
	// The fencing token: one more than the last leader's (FabricEpoch),
	// not the Lease's leaseTransitions, which restart at 0 when the Lease
	// is deleted.
	token, err := fabric.NextLeaderToken(ctx, l.state, o.Namespace)
	if err != nil {
		return fmt.Errorf("controller: drawing the leader token: %w", err)
	}
	o.Log.Info("leading", "leaderToken", token)
	ctx, cancel := context.WithCancelCause(ctx)
	// The last to wait for: the speaker goes before it.
	var networks sync.WaitGroup
	defer networks.Wait()
	defer cancel(nil)
	sp, err := speaker.Start(ctx, o.Speaker)
	if err != nil {
		return err
	}
	var since time.Time
	// The speaker stays if the leader's part froze. Else it goes without a
	// NOTIFICATION: the reflectors keep its routes for the next leader.
	defer func() {
		if errors.Is(context.Cause(ctx), errFrozen) {
			l.frozen, l.frozenSince = sp, since
			return
		}
		sp.Abandon()
	}()
	// The resync reads the FabricSubjects from this informer, and the
	// apiserver only for those it shows changed (Store.Changed).
	subjects, err := subjectCache(ctx, o)
	if err != nil {
		return err
	}
	// New stamps every FabricSubject with the token before the speaker
	// connects and the backend serves: from then on the previous leader's
	// writes of them are refused.
	b, err := fabric.New(ctx, fabric.Config{
		Store:      &fabric.CRDStore{Client: l.state, Cache: subjects, Namespace: o.Namespace, LeaderToken: token},
		Originator: sp, ResyncInterval: o.ResyncInterval, Log: o.Log.With("component", "backend"),
		Leading:  l.leading,
		Machines: l.machineUIDs, GCInterval: o.CollectInterval,
		Delegation: o.EnableDelegation,
	})
	if err != nil {
		return err
	}
	// Only now, with every route in, the sessions: the End-of-RIB that
	// ends the reflectors' wait for this backend follows its routes. It takes
	// the place of the frozen one, at the same address.
	l.letGo()
	since = time.Now()
	if err := sp.Connect(ctx); err != nil {
		return err
	}
	go b.Run(ctx)
	// Deposed (a newer leader's token refused a write) or no recent
	// renewal: the leader's part stops, and its speaker goes or freezes,
	// without waiting for the elector.
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-b.Deposed():
				cancel(fmt.Errorf("%w: a newer leader wrote the FabricSubjects", errDeposed))
				return
			case <-t.C:
				if err := l.leading(); err != nil {
					reason := errFrozen
					if ferr := sp.Freeze(context.WithoutCancel(ctx)); ferr != nil {
						reason, err = errDeposed, errors.Join(err, ferr)
					}
					cancel(fmt.Errorf("%w: %w", reason, err))
					return
				}
			}
		}
	}()
	conn, stop, err := serve(b, o.RuntimeEndpoint)
	if err != nil {
		return err
	}
	defer stop()
	// Read now, and not when the process started: a standby does not follow them.
	var cells *providercell.Cells
	if o.Cells.CertificateDir != "" {
		cells = providercell.New(o.Cells)
	}
	networks.Go(func() { l.keep(ctx, "the Network controller", l.runNetworks) })
	l.keep(ctx, "the networkprovider", func(ctx context.Context) error {
		l.provider.begins()
		// Its cells need no election of their own: this one covers the process.
		err := networkprovider.Run(ctx, networkprovider.Options{
			Plugin:                 o.Plugin,
			ProviderLeaseNamespace: o.ProviderLeaseNamespace,
			Hooks:                  l.hooks,
			Config:                 o.Config,
			NetworkRuntime:         conn,
			ResyncInterval:         o.ResyncInterval,
			DisableLeaderElection:  true,
			MetricsBindAddress:     "0",
			Cells:                  cells,
		})
		l.provider.ended(ctx, err)
		return err
	})
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errDeposed):
		o.Log.Error("stopping the leader's part", "reason", "Deposed", "error", cause)
		return cause
	case errors.Is(cause, errFrozen):
		return cause
	}
	return nil
}

// serve serves b on the unix socket endpoint, mode 0600, and returns a
// connection to it and a function that closes both.
func serve(b *fabric.Backend, endpoint string) (*grpc.ClientConn, func(), error) {
	if err := os.MkdirAll(filepath.Dir(strings.TrimPrefix(endpoint, "unix://")), 0o755); err != nil {
		return nil, nil, err
	}
	lis, err := ctlsock.Listen(endpoint)
	if err != nil {
		return nil, nil, err
	}
	srv := grpc.NewServer()
	b.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	conn, err := socket.Dial(endpoint)
	if err != nil {
		srv.Stop()
		return nil, nil, err
	}
	return conn, func() { _ = conn.Close(); srv.Stop() }, nil
}

// subjectCache starts an informer of the FabricSubjects in o.Namespace,
// stopped with ctx, and waits until it synced.
func subjectCache(ctx context.Context, o Options) (cache.Cache, error) {
	c, err := cache.New(o.StateConfig, cache.Options{Scheme: Scheme(), DefaultNamespaces: map[string]cache.Config{o.Namespace: {}},
		// A lost watch leaves the cache behind: the resync then reads more
		// from the apiserver, and misses another writer's create until it
		// comes back. Say so loudly.
		DefaultWatchErrorHandler: func(_ context.Context, _ *toolscache.Reflector, err error) {
			o.Log.Error("the FabricSubject informer cannot list or watch (may it list and watch fabricsubjects?)", "error", err)
		}})
	if err != nil {
		return nil, err
	}
	if _, err := c.GetInformer(ctx, &evpnv1alpha1.FabricSubject{}); err != nil {
		return nil, err
	}
	go func() {
		if err := c.Start(ctx); err != nil {
			o.Log.Error("the FabricSubject informer stopped", "error", err)
		}
	}()
	wait, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if !c.WaitForCacheSync(wait) {
		return nil, fmt.Errorf("controller: the FabricSubject informer did not sync within a minute (may it list and watch fabricsubjects?): %w", context.Cause(wait))
	}
	return c, nil
}

// machineUIDs lists every Machine of central, live and by pages, and
// returns their UIDs.
func (l *leader) machineUIDs(ctx context.Context) (map[string]bool, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	uids := map[string]bool{}
	var list computev1alpha1.MachineList
	for {
		if err := l.central.List(ctx, &list, client.Limit(500), client.Continue(list.Continue)); err != nil {
			return nil, err
		}
		for _, m := range list.Items {
			uids[string(m.UID)] = true
		}
		if list.Continue == "" {
			return uids, nil
		}
	}
}
