// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-evpn-node is the evpn host agent: the NetworkPlugin the
// computelet attaches interfaces through, and a receive-only fabric speaker
// whose routes it programs into the kernel's FDB. It needs CAP_NET_ADMIN
// and CAP_NET_RAW (root). Taps, bridges and VXLAN devices are the kernel's
// and outlive the agent, which re-adopts them when it starts.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase-provider-evpn/internal/cliflag"
	"github.com/ectobase/ectobase-provider-evpn/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-evpn/internal/flaghelp"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/node"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

const (
	defaultEndpoint = "unix:///run/ectobase/plugins/evpn-node.sock"
	defaultStateDir = "/var/lib/ectobase-evpn"
	// maxRestartTime is the largest graceful-restart time BGP can carry
	// (12 bits, RFC 4724).
	maxRestartTime = 4095
)

type config struct {
	endpoint  string
	dataplane dataplane.Netlink
	node      node.Config
	speaker   speaker.Config
	level     slog.Level
}

// flagValues are the flags' values, before parseFlags checks them.
type flagValues struct {
	c                  *config
	vtep, passwordFile string
	rrs                cliflag.Strings
	asn, grt, ttlHops  uint
}

// newFlagSet returns the binary's flags, bound to the values it returns.
func newFlagSet() (*flag.FlagSet, *flagValues) {
	fs := flag.NewFlagSet("ectobase-evpn-node", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	v := &flagValues{c: &config{}}
	c := v.c
	fs.StringVar(&c.endpoint, "endpoint", defaultEndpoint, "Unix socket the NetworkPlugin listens on, in the directory where the computelet finds its plugins.")
	fs.StringVar(&v.vtep, "vtep-address", "", "The host's VTEP address (IPv4): VXLAN source, BGP identifier and session source, and the host's part of every binding. The computelet's --storage-address must list it. Required.")
	fs.Var(&v.rrs, "rr", "Route reflector, IP or IP:port; repeatable. Required.")
	fs.UintVar(&v.asn, "asn", rr.DefaultASN, "The fabric's AS.")
	fs.UintVar(&v.grt, "graceful-restart-time", rr.DefaultGracefulRestartTime, "Graceful-restart time in seconds (1..4095).")
	fs.StringVar(&v.passwordFile, "bgp-password-file", "", "File with the TCP-MD5 password of the sessions (one line): the clients' password, the reflectors' --bgp-password-file, the same on every agent. The controllers' (the originators') password is another, which no agent gets. Default: none.")
	fs.UintVar(&v.ttlHops, "ttl-security-hops", 0, "GTSM: take packets only from peers at most this many hops away (1: directly connected); the reflectors must use it too. 0: off.")
	fs.StringVar(&c.node.StateDir, "state-dir", defaultStateDir, "Agent state (node.json).")
	fs.StringVar(&c.node.Fabric, "fabric", node.DefaultFabric, "The fabric this host is on: the evpn.ectobase.dev/fabric attribute the plugin advertises, which network classes select by; the controller's --fabric and the evpn.ectobase.dev/fabric label of the ComputeCells.")
	fs.IntVar(&c.node.TapQueues, "tap-queues", 1, "Queue pairs of every tap (multi-queue above 1).")
	fs.StringVar(&c.dataplane.SysctlDir, "sysctl-dir", dataplane.DefaultSysctlDir, "The host's network sysctls, where the agent sets its devices'; in a container, the host's /proc/sys/net mounted elsewhere (a container cannot have it writable at /proc/sys/net).")
	fs.TextVar(&c.level, "log-level", slog.LevelInfo, "Log level: debug, info, warn or error.")
	return fs, v
}

func parseFlags(args []string) (*config, error) {
	fs, v := newFlagSet()
	if err := flaghelp.Parse(fs, args); err != nil {
		return nil, err
	}
	c, vtep, passwordFile, rrs := v.c, v.vtep, v.passwordFile, v.rrs
	asn, grt, ttlHops := v.asn, v.grt, v.ttlHops
	addr, err := netip.ParseAddr(vtep)
	if err != nil || !addr.Is4() {
		return nil, fmt.Errorf("--vtep-address %q: an IPv4 address is required", vtep)
	}
	if len(rrs) == 0 {
		return nil, errors.New("--rr is required")
	}
	if !strings.HasPrefix(c.endpoint, "unix:///") {
		return nil, fmt.Errorf("--endpoint %q: must be a unix socket, unix:///abs/path", c.endpoint)
	}
	if err := node.ValidFabric(c.node.Fabric); err != nil {
		return nil, fmt.Errorf("--fabric: %w", err)
	}
	if c.node.TapQueues < 1 {
		return nil, fmt.Errorf("--tap-queues %d: at least 1", c.node.TapQueues)
	}
	if asn == 0 || asn > math.MaxUint32 {
		return nil, fmt.Errorf("--asn %d: not an AS number (1..%d)", asn, uint64(math.MaxUint32))
	}
	if grt == 0 || grt > maxRestartTime {
		return nil, fmt.Errorf("--graceful-restart-time %d: want 1..%d", grt, maxRestartTime)
	}
	if ttlHops > 254 {
		return nil, fmt.Errorf("--ttl-security-hops %d: want 0..254", ttlHops)
	}
	pw, err := cliflag.PasswordFile(passwordFile)
	if err != nil {
		return nil, fmt.Errorf("--bgp-password-file: %w", err)
	}
	c.node.VTEP = addr
	c.speaker = speaker.Config{
		ASN: uint32(asn), RouterID: vtep, LocalAddress: vtep, RRs: rrs, GracefulRestartTime: uint32(grt),
		ReceiveOnly: true, Password: pw, TTLSecurityHops: uint8(ttlHops),
	}
	return c, nil
}

func main() { os.Exit(runMain(os.Args[1:])) }

func runMain(args []string) int {
	c, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-evpn-node --vtep-address=IP --rr=IP[:port] [--rr=…] [--endpoint=unix:///...] [--state-dir=DIR] [--tap-queues=1] [--fabric=default] [--asn=65000] [--graceful-restart-time=120] [--bgp-password-file=PATH] [--ttl-security-hops=N] [--log-level=info]")
		fmt.Fprintln(os.Stderr, err)
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: c.level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, c, log); err != nil {
		log.Error("running the evpn agent", "error", err)
		return 1
	}
	return 0
}

// run serves the NetworkPlugin and programs the FDB until ctx ends. The
// kernel's state stays, and the speaker goes without a NOTIFICATION (as a
// process exit): the reflectors keep nothing of it, it originates nothing.
func run(ctx context.Context, c *config, log *slog.Logger) error {
	dp := c.dataplane
	c.node.Dataplane, c.node.Log = dp, log
	n, err := node.New(c.node)
	if err != nil {
		return err
	}
	defer n.Close()
	c.speaker.Log = log.With("component", "speaker")
	sp, err := speaker.Start(ctx, c.speaker)
	if err != nil {
		return err
	}
	defer sp.Abandon()
	// Receive-only: nothing to originate first, so the sessions at once.
	if err := sp.Connect(ctx); err != nil {
		return err
	}
	agent := &node.Agent{Node: n, Fabric: sp, Dataplane: dp, VTEP: c.node.VTEP, Log: log}
	errc := make(chan error, 2)
	go func() { errc <- agent.Run(ctx) }()
	if err := os.MkdirAll(filepath.Dir(strings.TrimPrefix(c.endpoint, "unix://")), 0o755); err != nil {
		return err
	}
	lis, err := ctlsock.Listen(c.endpoint)
	if err != nil {
		return err
	}
	srv := grpc.NewServer()
	n.Register(srv)
	defer srv.Stop()
	go func() { errc <- srv.Serve(lis) }()
	log.Info("serving the NetworkPlugin", "endpoint", c.endpoint, "vtep", c.node.VTEP, "rrs", c.speaker.RRs)
	select {
	case <-ctx.Done():
		gracefulStop(srv, gracePeriod)
		return nil
	case err := <-errc:
		return err
	}
}

// gracePeriod is how long a stop waits for the NetworkPlugin's calls.
const gracePeriod = 5 * time.Second

// gracefulStop stops srv when its calls finished, or after grace.
func gracefulStop(srv *grpc.Server, grace time.Duration) {
	done := make(chan struct{})
	go func() { srv.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(grace):
		srv.Stop()
		<-done
	}
}
