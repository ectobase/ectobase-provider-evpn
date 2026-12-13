// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package controller is the evpn provider's central component
// (ectobase-evpn-controller): the Network controller, and, on the leader
// only, the fabric speaker, the NetworkRuntime backend served in-process
// over a unix socket, and core's networkpoollet with this provider's hooks.
// One leader election covers all of them, so the networkpoollet always
// talks to a backend whose speaker runs.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/networkpoollet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-evpn/pkg/fabric"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// Defaults.
const (
	DefaultClass           = "evpn"
	DefaultFabric          = "default"
	DefaultNamespace       = "ectobase-evpn-system"
	DefaultFabricMTU       = 1500
	DefaultRuntimeEndpoint = "unix:///run/ectobase/evpn-runtime.sock"
	// The backend speaker's timers (seconds). A lost leader's routes stay at
	// the reflectors for at most the hold time (when its host dies; a
	// process exit or a lost lease closes the sessions at once) and then the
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
	// Class is the network provider class served. Default DefaultClass.
	Class string
	// Fabric is the evpn.ectobase.dev/fabric label value of the pools
	// whose hosts run the agent. Default DefaultFabric.
	Fabric string
	// VNIs is the range Networks get their VNI from. Required, within
	// 1..evpncontext.MaxVNI.
	VNIs VNIRange
	// FabricMTU is the underlay's MTU. Default DefaultFabricMTU.
	FabricMTU int32
	// Namespace holds the FabricSubjects and the leader-election Lease.
	// Default DefaultNamespace.
	Namespace string
	// Speaker configures the backend's speaker; Restarting and OriginateOnly
	// are set, and zero timers get the defaults above. RouterID, LocalAddress
	// and RRs are required.
	Speaker speaker.Config
	// RuntimeEndpoint is where the backend is served, for the
	// networkpoollet. Default DefaultRuntimeEndpoint.
	RuntimeEndpoint string
	// ResyncInterval of the networkpoollet and the backend. Default 10 s.
	ResyncInterval time.Duration
	// DisableLeaderElection turns leader election off (tests).
	DisableLeaderElection bool
	// MetricsBindAddress; "0" or empty disables metrics.
	MetricsBindAddress string
	Log                *slog.Logger
}

func (o *Options) complete() error {
	if o.Config == nil || o.Speaker.RouterID == "" || o.Speaker.LocalAddress == "" || len(o.Speaker.RRs) == 0 || o.VNIs.First == 0 {
		return errors.New("controller: Config, Speaker.RouterID, Speaker.LocalAddress (the reflectors' --originator), Speaker.RRs and VNIs are required")
	}
	if o.VNIs.First < 1 || o.VNIs.Last < o.VNIs.First || o.VNIs.Last > 65535 {
		return fmt.Errorf("controller: VNI range %d-%d is not within 1-65535", o.VNIs.First, o.VNIs.Last)
	}
	if o.Class == "" {
		o.Class = DefaultClass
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
	if o.MetricsBindAddress == "" {
		o.MetricsBindAddress = "0"
	}
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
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

// Scheme has client-go's and evpn.ectobase.dev's types.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(evpnv1alpha1.AddToScheme(s))
	return s
}

// LeaderElectionID is the name of the leader-election Lease in Namespace.
const LeaderElectionID = "ectobase-evpn-controller.evpn.ectobase.dev"

// Run runs the controller until ctx is done or it loses its leadership.
// When the leader's part stops (ctx done, or the Lease lost) it abandons
// its speaker before Run returns: the BGP sessions drop without a
// NOTIFICATION, and the reflectors keep its routes for the
// graceful-restart time until the next leader originates them again.
func Run(ctx context.Context, o Options) error {
	if err := o.complete(); err != nil {
		return err
	}
	ctrl.SetLogger(logr.FromSlogHandler(o.Log.Handler()))
	l := &leader{o: o, done: make(chan struct{})}
	mo := ctrl.Options{
		Scheme:  Scheme(),
		Metrics: metricsserver.Options{BindAddress: o.MetricsBindAddress},
		// As core's networkpoollet: Run may run more than once in a process
		// (tests), and its controllers' names are fixed.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	}
	if !o.DisableLeaderElection {
		lock, err := leaseLock(o)
		if err != nil {
			return err
		}
		l.lock = lock
		mo.LeaderElection, mo.LeaderElectionResourceLockInterface = true, lock
	}
	mgr, err := ctrl.NewManager(o.Config, mo)
	if err != nil {
		return fmt.Errorf("controller: the manager: %w", err)
	}
	direct, err := client.New(o.Config, client.Options{Scheme: Scheme()})
	if err != nil {
		return err
	}
	l.direct = direct
	if err := (&NetworkReconciler{Client: mgr.GetClient(), Reader: direct, VNIs: o.VNIs, FabricMTU: o.FabricMTU}).SetupWithManager(mgr); err != nil {
		return err
	}
	if err := mgr.Add(l); err != nil {
		return err
	}
	err = mgr.Start(ctx)
	// A lost Lease stops the manager without waiting for its runnables:
	// wait for the leader's part, so its speaker is gone when Run returns.
	if l.started.Load() {
		<-l.done
	}
	return err
}

// leaseLock is the leader-election Lease, with an identity of this
// process that leader.Start can compare with the Lease's holder.
func leaseLock(o Options) (resourcelock.Interface, error) {
	host, err := os.Hostname()
	if err != nil {
		return nil, err
	}
	cfg := rest.AddUserAgent(rest.CopyConfig(o.Config), "leader-election")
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

// leader runs the fabric on the leader: speaker, backend, networkpoollet.
type leader struct {
	o      Options
	direct client.Client
	// lock is the leader-election Lease; nil without leader election.
	lock resourcelock.Interface
	// started is set when Start begins; done is closed when it returned.
	started atomic.Bool
	done    chan struct{}
}

func (l *leader) NeedLeaderElection() bool { return true }

// token is the leader's fencing token: the Lease's leaseTransitions, which
// the election raised when this process took it over. It fails when the
// Lease is not this process's (any more). It reads the Lease itself:
// the lock is the elector's, and its Get, which caches the Lease it read,
// is not safe to call beside the elector's.
func (l *leader) token(ctx context.Context) (int64, error) {
	if l.lock == nil {
		return 0, nil
	}
	lease := &coordinationv1.Lease{}
	if err := l.direct.Get(ctx, client.ObjectKey{Namespace: l.o.Namespace, Name: LeaderElectionID}, lease); err != nil {
		return 0, fmt.Errorf("controller: reading the leader-election Lease: %w", err)
	}
	if holder := ptr.Deref(lease.Spec.HolderIdentity, ""); holder != l.lock.Identity() {
		return 0, fmt.Errorf("controller: the leader-election Lease is %q's, not this process's", holder)
	}
	return int64(ptr.Deref(lease.Spec.LeaseTransitions, 0)), nil
}

func (l *leader) Start(ctx context.Context) error {
	l.started.Store(true)
	defer close(l.done)
	o := l.o
	token, err := l.token(ctx)
	if err != nil {
		return err
	}
	sp, err := speaker.Start(ctx, o.Speaker)
	if err != nil {
		return err
	}
	// However the leader's part ends, the speaker goes without a
	// NOTIFICATION: the reflectors keep its routes for the next leader.
	defer sp.Abandon()
	b, err := fabric.New(ctx, fabric.Config{
		Store:      &fabric.CRDStore{Client: l.direct, Namespace: o.Namespace, LeaderToken: token},
		Originator: sp, ResyncInterval: o.ResyncInterval, Log: o.Log.With("component", "backend"),
	})
	if err != nil {
		return err
	}
	// Only now, with every route in, the sessions: the End-of-RIB that
	// ends the reflectors' wait for this backend follows its routes.
	if err := sp.Connect(ctx); err != nil {
		return err
	}
	go b.Run(ctx)
	conn, stop, err := serve(b, o.RuntimeEndpoint)
	if err != nil {
		return err
	}
	defer stop()
	return networkpoollet.Run(ctx, networkpoollet.Options{
		Class:                 o.Class,
		Hooks:                 &Hooks{Client: l.direct, Reader: l.direct, Fabric: o.Fabric},
		Config:                o.Config,
		NetworkRuntime:        conn,
		ResyncInterval:        o.ResyncInterval,
		DisableLeaderElection: true,
		MetricsBindAddress:    "0",
	})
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
