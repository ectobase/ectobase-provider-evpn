// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-evpn-rr is the fabric's route reflector (pkg/rr). On
// SIGTERM or SIGINT it exits without stopping its speaker: its clients see
// the sessions drop without a NOTIFICATION and keep its routes for the
// graceful-restart time, so a restart blackholes nothing.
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
	"syscall"

	"github.com/ectobase/ectobase-provider-evpn/internal/cliflag"
	"github.com/ectobase/ectobase-provider-evpn/internal/flaghelp"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
)

func main() { os.Exit(runMain(os.Args[1:])) }

// flagValues are the flags' values, before parseFlags checks them.
type flagValues struct {
	c                                            rr.Config
	listen, clients, originators                 cliflag.Strings
	asn, grt, deferral, hold, keepalive, ttlHops uint
	passwordFile, originatorPasswordFile         string
	port                                         int
	level                                        slog.Level
}

// newFlagSet returns the binary's flags, bound to the values it returns.
func newFlagSet() (*flag.FlagSet, *flagValues) {
	fs := flag.NewFlagSet("ectobase-evpn-rr", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	v := &flagValues{}
	c := &v.c
	fs.StringVar(&c.RouterID, "router-id", "", "BGP identifier and cluster id (an IPv4 address). Required.")
	fs.Var(&v.listen, "listen-address", "Address to accept sessions on; repeatable. Default: all.")
	fs.IntVar(&v.port, "port", rr.DefaultPort, "BGP port.")
	fs.Var(&v.clients, "clients", "CIDR prefix the agents connect from; repeatable. Required.")
	fs.Var(&v.originators, "originator", "Address a backend (each controller replica's --bgp-local-address) connects from; repeatable. Required: after a start the reflector waits for their End-of-RIB.")
	fs.UintVar(&v.asn, "asn", rr.DefaultASN, "The fabric's AS.")
	fs.UintVar(&v.grt, "graceful-restart-time", rr.DefaultGracefulRestartTime, "Graceful-restart time in seconds.")
	fs.UintVar(&v.deferral, "deferral-time", rr.DefaultDeferralTime, "Seconds to wait at most, after a start, for the originators' End-of-RIB.")
	fs.UintVar(&v.hold, "hold-time", 0, "BGP hold time in seconds: 0 (GoBGP's 90) or at least 3.")
	fs.UintVar(&v.keepalive, "keepalive", 0, "BGP keepalive interval in seconds, at most a third of the hold time; 0: a third of it.")
	fs.StringVar(&v.passwordFile, "bgp-password-file", "", "File with the TCP-MD5 password of the clients' sessions (one line); every agent needs the same. Requires --originator-password-file. Default: none.")
	fs.StringVar(&v.originatorPasswordFile, "originator-password-file", "", "File with the TCP-MD5 password of the originators' sessions (one line), another than the clients': the controller replicas need it, the agents never get it. Default: none.")
	fs.UintVar(&v.ttlHops, "ttl-security-hops", 0, "GTSM: accept sessions only from peers at most this many hops away (1: directly connected), which must use it too; 0: off.")
	fs.TextVar(&v.level, "log-level", slog.LevelInfo, "Log level: debug, info, warn or error.")
	return fs, v
}

func parseFlags(args []string) (rr.Config, slog.Level, error) {
	fs, v := newFlagSet()
	if err := flaghelp.Parse(fs, args); err != nil {
		return rr.Config{}, 0, err
	}
	c, listen, clients, originators := v.c, v.listen, v.clients, v.originators
	asn, grt, deferral, hold, keepalive, ttlHops := v.asn, v.grt, v.deferral, v.hold, v.keepalive, v.ttlHops
	passwordFile, originatorPasswordFile, port, level := v.passwordFile, v.originatorPasswordFile, v.port, v.level
	if c.RouterID == "" || len(clients) == 0 || len(originators) == 0 {
		return rr.Config{}, 0, errors.New("--router-id, --clients and --originator are required")
	}
	if asn == 0 || asn > math.MaxUint32 {
		return rr.Config{}, 0, fmt.Errorf("--asn %d: not an AS number (1..%d)", asn, uint64(math.MaxUint32))
	}
	if hold != 0 && hold < 3 || hold > 65535 {
		return rr.Config{}, 0, fmt.Errorf("--hold-time %d: want 0 or 3..65535", hold)
	}
	if keepalive == 0 {
		keepalive = hold / 3
	}
	if hold != 0 && keepalive > hold/3 || hold == 0 && keepalive != 0 {
		return rr.Config{}, 0, fmt.Errorf("--keepalive %d: want at most a third of --hold-time %d", keepalive, hold)
	}
	if ttlHops > 254 {
		return rr.Config{}, 0, fmt.Errorf("--ttl-security-hops %d: want 0..254", ttlHops)
	}
	pw, err := cliflag.PasswordFile(passwordFile)
	if err != nil {
		return rr.Config{}, 0, fmt.Errorf("--bgp-password-file: %w", err)
	}
	opw, err := cliflag.PasswordFile(originatorPasswordFile)
	if err != nil {
		return rr.Config{}, 0, fmt.Errorf("--originator-password-file: %w", err)
	}
	if pw != "" && opw == "" {
		return rr.Config{}, 0, errors.New("--bgp-password-file needs --originator-password-file: the originators' sessions would not be authenticated")
	}
	if pw != "" && pw == opw {
		return rr.Config{}, 0, errors.New("--originator-password-file has the clients' password: a client could pass for an originator")
	}
	c.Password, c.OriginatorPassword, c.TTLSecurityHops = pw, opw, uint8(ttlHops)
	for _, o := range originators {
		a, err := netip.ParseAddr(o)
		if err != nil {
			return rr.Config{}, 0, fmt.Errorf("--originator %q: not an IP address", o)
		}
		c.Originators = append(c.Originators, a)
	}
	prefixes, err := cliflag.Prefixes(clients)
	if err != nil {
		return rr.Config{}, 0, fmt.Errorf("--clients: %w", err)
	}
	c.ListenAddresses, c.Port, c.Clients = listen, int32(port), prefixes
	c.ASN, c.GracefulRestartTime, c.DeferralTime = uint32(asn), uint32(grt), uint32(deferral)
	c.HoldTime, c.KeepaliveInterval = uint64(hold), uint64(keepalive)
	return c, level, nil
}

func runMain(args []string) int {
	c, level, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-evpn-rr --router-id=IP --clients=CIDR [--clients=CIDR…] --originator=IP [--originator=IP…] [--listen-address=IP…] [--port=179] [--asn=65000] [--graceful-restart-time=120] [--deferral-time=30] [--hold-time=90] [--keepalive=30] [--bgp-password-file=PATH --originator-password-file=PATH] [--ttl-security-hops=N]")
		fmt.Fprintln(os.Stderr, err)
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	c.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if _, err := rr.Start(ctx, c); err != nil {
		c.Log.Error("starting the route reflector", "error", err)
		return 1
	}
	c.Log.Info("reflecting", "routerID", c.RouterID, "port", c.Port, "clients", c.Clients)
	<-ctx.Done()
	// No Stop: the sessions drop without a NOTIFICATION (graceful restart).
	return 0
}
