// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-evpn-controller is the evpn provider's central
// component (pkg/controller): the Network controller and, on the leader,
// the NetworkRuntime backend with its speaker and core's networkprovider.
// It runs against central's kube-apiserver, where the operator applied
// config/crd/bases and the permissions of
// deploy/rbac/ectobase-evpn-controller.yaml. With --cells-config it serves
// cells directly as well, also while central is away, and with
// --state-kubeconfig it keeps the fabric's state in another API server.
//
// ectobase-evpn-controller --register=SERVICEACCOUNT instead registers that
// ServiceAccount as the provider's identity and exits. An installer (the
// chart's install hook) runs it: central lets no provider register itself.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"

	"github.com/ectobase/ectobase-provider-evpn/internal/cliflag"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
)

// maxRestartTime is the largest graceful-restart time BGP can carry (12
// bits, RFC 4724).
const maxRestartTime = 4095

type config struct {
	kubeconfig string
	// stateKubeconfig is the state API's; empty: central's.
	stateKubeconfig string
	options         controller.Options
	level           slog.Level
	// register, when set, is the ServiceAccount to register instead of
	// running the controller.
	register string
}

// parseVNIRange parses FIRST-LAST.
func parseVNIRange(s string) (controller.VNIRange, error) {
	a, b, ok := strings.Cut(s, "-")
	first, err1 := strconv.ParseInt(a, 10, 32)
	last, err2 := strconv.ParseInt(b, 10, 32)
	if !ok || err1 != nil || err2 != nil || first < 1 || last < first || last > 65535 {
		return controller.VNIRange{}, fmt.Errorf("--vni-range %q: want FIRST-LAST within 1-65535", s)
	}
	return controller.VNIRange{First: int32(first), Last: int32(last)}, nil
}

// flagValues are the flags' values, before parseFlags checks them.
type flagValues struct {
	c                                  *config
	vnis, passwordFile                 string
	cellsConfig                        string
	rrs                                cliflag.Strings
	asn, grt, hold, keepalive, ttlHops uint
	fabricMTU                          int
	leaderElect                        bool
}

// newFlagSet returns the binary's flags, bound to the values it returns.
func newFlagSet() (*flag.FlagSet, *flagValues) {
	fs := flag.NewFlagSet("ectobase-evpn-controller", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	v := &flagValues{c: &config{}}
	c, o := v.c, &v.c.options
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "Central's kubeconfig; empty uses the in-cluster config or $KUBECONFIG.")
	fs.StringVar(&c.stateKubeconfig, "state-kubeconfig", "", "Kubeconfig of the API server that holds the FabricSubjects, the FabricEpoch and the leader-election Lease, in --namespace; empty: central's. A cell recovers its Machines only while this one answers, whether central does or not. Never change it on a running fabric: the state is not moved.")
	fs.StringVar(&v.cellsConfig, "cells-config", "", "File that lists the cells to serve directly (cells: [{name, uid, kubeconfig, hostRanges}]), read once at the start. Every replica needs the same one. Empty: none.")
	fs.BoolVar(&o.EnableDelegation, "enable-delegation", false, "Let central delegate the network of a Machine to the cell it runs in (eri.ectobase.dev/delegation), which --cells-config needs. Never turn it off again while delegations exist.")
	fs.StringVar(&c.register, "register", "", "Register this ServiceAccount of central's namespace "+runtimev1alpha1.ProviderNamespace+" as the provider's identity, on the NetworkPlugin "+controller.DefaultPlugin+", and exit. Needs no other flag but --kubeconfig.")
	fs.StringVar(&v.vnis, "vni-range", "10000-19999", "VNIs the Networks get, FIRST-LAST, within 1-65535.")
	fs.StringVar(&o.Fabric, "fabric", controller.DefaultFabric, "The evpn.ectobase.dev/fabric label value of the ComputeCells whose hosts run the agent.")
	fs.IntVar(&v.fabricMTU, "fabric-mtu", controller.DefaultFabricMTU, "The underlay's MTU; a Network's MTU is at most 50 less.")
	fs.StringVar(&o.Namespace, "namespace", controller.DefaultNamespace, "Namespace of the FabricSubjects, the FabricEpoch and the leader-election Lease, in the API server of --state-kubeconfig.")
	fs.StringVar(&o.ProviderLeaseNamespace, "provider-lease-namespace", runtimev1alpha1.DefaultProviderLeaseNamespace, "Central namespace of the networkprovider's provider Lease (network-plugin.evpn.ectobase.dev): the core controller manager's --provider-lease-namespace, where central looks for it.")
	fs.StringVar(&o.Speaker.RouterID, "router-id", "", "The backend speaker's BGP identifier (an IPv4 address). Required.")
	fs.StringVar(&o.Speaker.LocalAddress, "bgp-local-address", "", "Source address of the backend's BGP sessions: an --originator of every reflector. Required.")
	fs.Var(&v.rrs, "rr", "Route reflector, IP or IP:port; repeatable. Required.")
	fs.UintVar(&v.asn, "asn", rr.DefaultASN, "The fabric's AS.")
	fs.UintVar(&v.grt, "bgp-graceful-restart-time", controller.DefaultGracefulRestartTime, "Graceful-restart time in seconds (1..4095): how long the reflectors keep a lost leader's routes.")
	fs.UintVar(&v.hold, "bgp-hold-time", controller.DefaultHoldTime, "BGP hold time in seconds, at least 3.")
	fs.UintVar(&v.keepalive, "bgp-keepalive", controller.DefaultKeepalive, "BGP keepalive interval in seconds, 1 to a third of the hold time.")
	fs.StringVar(&v.passwordFile, "bgp-password-file", "", "File with the TCP-MD5 password of the sessions (one line): the reflectors' --originator-password-file, never the agents' password. Default: none.")
	fs.UintVar(&v.ttlHops, "ttl-security-hops", 0, "GTSM: take packets only from peers at most this many hops away (1: directly connected); the reflectors must use it too. 0: off.")
	fs.StringVar(&o.RuntimeEndpoint, "runtime-endpoint", controller.DefaultRuntimeEndpoint, "Unix socket of the in-process NetworkRuntime backend.")
	fs.DurationVar(&o.ResyncInterval, "resync-interval", 10*time.Second, "How often grants are committed again and the routes synced.")
	fs.DurationVar(&o.AddressFenceDuration, "address-fence-duration", controller.DefaultAddressFenceDuration, "How long a Fence with host addresses cuts off every attachment on those hosts, at most: until each Machine whose Fence carried the address recovered and is unfenced, a fenced Machine's next epoch shows the host alive, or this long after the Fence. No Machine is placed on the host meanwhile.")
	fs.DurationVar(&o.CollectInterval, "collect-interval", controller.DefaultCollectInterval, "How often leases without grants and the backend's subjects are checked against the Machines, and those of gone Machines deleted.")
	fs.BoolVar(&v.leaderElect, "leader-elect", true, "Elect a leader: only it runs the speaker, the backend and the networkprovider.")
	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", "0", "Metrics address; 0 disables them.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", ":8091", "Address of the liveness (/healthz) and readiness (/readyz) probes; 0 disables them.")
	fs.TextVar(&c.level, "log-level", slog.LevelInfo, "Log level: debug, info, warn or error.")
	return fs, v
}

func parseFlags(args []string) (*config, error) {
	fs, v := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	c, o := v.c, &v.c.options
	if c.register != "" {
		return c, nil
	}
	vnis, passwordFile, rrs := v.vnis, v.passwordFile, v.rrs
	asn, grt, hold, keepalive, ttlHops := v.asn, v.grt, v.hold, v.keepalive, v.ttlHops
	fabricMTU, leaderElect := v.fabricMTU, v.leaderElect
	var err error
	if o.VNIs, err = parseVNIRange(vnis); err != nil {
		return nil, err
	}
	if o.Speaker.RouterID == "" || o.Speaker.LocalAddress == "" || len(rrs) == 0 {
		return nil, errors.New("--router-id, --bgp-local-address and --rr are required")
	}
	if o.ProviderLeaseNamespace == "" {
		return nil, errors.New("--provider-lease-namespace must not be empty")
	}
	if asn == 0 || asn > math.MaxUint32 {
		return nil, fmt.Errorf("--asn %d: not an AS number (1..%d)", asn, uint64(math.MaxUint32))
	}
	if grt == 0 || grt > maxRestartTime {
		return nil, fmt.Errorf("--bgp-graceful-restart-time %d: want 1..%d", grt, maxRestartTime)
	}
	if hold < 3 || hold > 65535 {
		return nil, fmt.Errorf("--bgp-hold-time %d: want 3..65535", hold)
	}
	if keepalive == 0 || keepalive > hold/3 {
		return nil, fmt.Errorf("--bgp-keepalive %d: want 1 to a third of --bgp-hold-time %d", keepalive, hold)
	}
	if ttlHops > 254 {
		return nil, fmt.Errorf("--ttl-security-hops %d: want 0..254", ttlHops)
	}
	if fabricMTU < 1 || fabricMTU > math.MaxInt32 {
		return nil, fmt.Errorf("--fabric-mtu %d: out of range", fabricMTU)
	}
	if o.Speaker.Password, err = cliflag.PasswordFile(passwordFile); err != nil {
		return nil, fmt.Errorf("--bgp-password-file: %w", err)
	}
	if v.cellsConfig != "" {
		if o.Cells, err = providercell.Load(v.cellsConfig); err != nil {
			return nil, fmt.Errorf("--cells-config: %w", err)
		}
	}
	// The chart's $(HOST_IP):8091 on an IPv6 node: a bare IPv6 address
	// and a port, split at the last colon.
	if a := o.HealthProbeBindAddress; strings.Count(a, ":") > 1 && !strings.HasPrefix(a, "[") {
		i := strings.LastIndex(a, ":")
		o.HealthProbeBindAddress = net.JoinHostPort(a[:i], a[i+1:])
	}
	o.Speaker.RRs, o.Speaker.ASN, o.Speaker.GracefulRestartTime = rrs, uint32(asn), uint32(grt)
	o.Speaker.HoldTime, o.Speaker.KeepaliveInterval, o.Speaker.TTLSecurityHops = uint64(hold), uint64(keepalive), uint8(ttlHops)
	o.FabricMTU, o.DisableLeaderElection = int32(fabricMTU), !leaderElect
	return c, nil
}

func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return ctrl.GetConfig()
}

func main() { os.Exit(runMain(os.Args[1:])) }

func runMain(args []string) int {
	c, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-evpn-controller --router-id=IP --bgp-local-address=IP --rr=IP[:port] [--rr=…] [--vni-range=10000-19999] [--fabric=default] [--fabric-mtu=1500] [--namespace=ectobase-evpn-system] [--provider-lease-namespace=ectobase-system] [--kubeconfig=PATH] [--state-kubeconfig=PATH] [--cells-config=PATH] [--enable-delegation] [--bgp-graceful-restart-time=30] [--bgp-hold-time=9] [--bgp-keepalive=3] [--bgp-password-file=PATH] [--ttl-security-hops=N] [--leader-elect=false] …\n       ectobase-evpn-controller --register=SERVICEACCOUNT [--kubeconfig=PATH]")
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: c.level}))
	// Loaded before the signal handler, which a process may set up once.
	if _, err := restConfig(c.kubeconfig); err != nil {
		log.Error("loading central's kubeconfig", "error", err)
		return 1
	}
	if c.register != "" {
		if err := register(c, log); err != nil {
			log.Error("registering the provider", "error", err)
			return 1
		}
		return 0
	}
	if err := run(ctrl.SetupSignalHandler(), c, log); err != nil {
		log.Error("running the controller", "error", err)
		return 1
	}
	return 0
}

// registerTimeout bounds register; the Job that runs it tries again.
const registerTimeout = time.Minute

// register registers the ServiceAccount c.register as the provider.
func register(c *config, log *slog.Logger) error {
	cfg, err := restConfig(c.kubeconfig)
	if err != nil {
		return fmt.Errorf("loading central's kubeconfig: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), registerTimeout)
	defer cancel()
	cl, err := client.New(cfg, client.Options{Scheme: controller.Scheme()})
	if err != nil {
		return err
	}
	if err := controller.RegisterPlugin(ctx, cl, c.register); err != nil {
		return err
	}
	log.Info("registered the provider", "plugin", controller.DefaultPlugin, "serviceAccount", c.register)
	return nil
}

// run runs the controller against central until ctx ends or it loses its
// leadership.
func run(ctx context.Context, c *config, log *slog.Logger) error {
	cfg, err := restConfig(c.kubeconfig)
	if err != nil {
		return fmt.Errorf("loading central's kubeconfig: %w", err)
	}
	o := c.options
	o.Config, o.Log = cfg, log
	if c.stateKubeconfig != "" {
		if o.StateConfig, err = clientcmd.BuildConfigFromFlags("", c.stateKubeconfig); err != nil {
			return fmt.Errorf("loading the state API's kubeconfig: %w", err)
		}
	}
	return controller.Run(ctx, o)
}
