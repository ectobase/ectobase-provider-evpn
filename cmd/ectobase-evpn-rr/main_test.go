// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// TestMain runs the binary's main when re-executed by a test.
func TestMain(m *testing.M) {
	if os.Getenv("ECTOBASE_EVPN_RR_MAIN") == "1" {
		os.Exit(runMain(os.Args[1:]))
	}
	os.Exit(m.Run())
}

func TestFlags(t *testing.T) {
	c, _, err := parseFlags([]string{"--router-id=10.255.0.1", "--clients=192.168.1.0/24,10.0.0.0/8", "--clients=127.0.0.0/8", "--port=1179", "--originator=10.0.0.5"})
	if err != nil {
		t.Fatal(err)
	}
	want := []netip.Prefix{netip.MustParsePrefix("192.168.1.0/24"), netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("127.0.0.0/8")}
	if !reflect.DeepEqual(c.Clients, want) || c.Port != 1179 || c.ASN != 65000 || c.GracefulRestartTime != 120 || c.DeferralTime != 30 || len(c.Originators) != 1 || c.Originators[0] != netip.MustParseAddr("10.0.0.5") {
		t.Fatalf("config %+v", c)
	}
	if c, _, err := parseFlags([]string{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--asn=4200000001"}); err != nil || c.ASN != 4200000001 {
		t.Fatalf("a four-octet AS: %d, %v", c.ASN, err)
	}
	if c, _, err := parseFlags([]string{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--hold-time=9", "--keepalive=3"}); err != nil || c.HoldTime != 9 || c.KeepaliveInterval != 3 {
		t.Fatalf("timers: %d, %d, %v", c.HoldTime, c.KeepaliveInterval, err)
	}
	pw := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pw, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	opw := filepath.Join(t.TempDir(), "opw")
	if err := os.WriteFile(opw, []byte("0r1g1n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c, _, err := parseFlags([]string{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--bgp-password-file=" + pw, "--originator-password-file=" + opw, "--ttl-security-hops=2"}); err != nil ||
		c.Password != "s3cret" || c.OriginatorPassword != "0r1g1n" || c.TTLSecurityHops != 2 {
		t.Fatalf("auth: %q, %q, %d, %v", c.Password, c.OriginatorPassword, c.TTLSecurityHops, err)
	}
	// The clients' password alone would leave the originators' sessions
	// open, and one password for both would let a client pass for an
	// originator: both refused.
	for _, bad := range [][]string{
		{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--bgp-password-file=" + pw},
		{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--bgp-password-file=" + pw, "--originator-password-file=" + pw},
		{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--bgp-password-file=" + pw, "--originator-password-file=/nonexistent"},
	} {
		if _, _, err := parseFlags(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
	if c, _, err := parseFlags([]string{"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--originator-password-file=" + opw}); err != nil || c.Password != "" || c.OriginatorPassword != "0r1g1n" {
		t.Fatalf("an originator password alone: %q, %q, %v", c.Password, c.OriginatorPassword, err)
	}
	for _, bad := range [][]string{{"--clients=10.0.0.0/8", "--originator=10.0.0.5"}, {"--router-id=10.255.0.1", "--originator=10.0.0.5"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8"}, {"--router-id=10.255.0.1", "--clients=nope", "--originator=10.0.0.5"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=x"}, {"--what"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--asn=0"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--asn=4294967296"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--hold-time=2"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--hold-time=9", "--keepalive=4"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--bgp-password-file=/nonexistent"}, {"--router-id=10.255.0.1", "--clients=10.0.0.0/8", "--originator=10.0.0.5", "--ttl-security-hops=255"}} {
		if _, _, err := parseFlags(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

// startRR runs the binary at addr, host:port, as a child process. Of a flag that is
// given twice the later one wins.
func startRR(t *testing.T, addr string, originator string, flags ...string) *exec.Cmd {
	t.Helper()
	at := netip.MustParseAddrPort(addr)
	cmd := exec.Command(os.Args[0], append([]string{"--router-id=" + at.Addr().String(), "--listen-address=" + at.Addr().String(), fmt.Sprintf("--port=%d", at.Port()),
		"--clients=127.0.0.0/8", "--originator=" + originator, "--deferral-time=30"}, flags...)...)
	cmd.Env = append(os.Environ(), "ECTOBASE_EVPN_RR_MAIN=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	return cmd
}

// TestRestartKeepsTheFabric: the route reflector restarts (SIGTERM, then a
// new process) while a backend originates and an agent's speaker receives;
// the backend is cut off too and comes back 8 s after the new reflector, long
// after the agent reconnected: the reflector waits for it. (For a backend that
// restarts itself it does not: docs/how-it-works/limits.md, Known gaps.) Whenever the agent's speaker says it is
// synced (View: the condition on which the agent programs the FDB), it
// holds every route: the agent never removes an entry because of the
// restart. Afterwards new routes flow.
func TestRestartKeepsTheFabric(t *testing.T) {
	addr := freeAddr(t)
	backendAddr := bgptest.Loopback(t)
	first := startRR(t, addr, backendAddr)
	start := func(local string, restarting bool, rs ...routes.Route) *speaker.Speaker {
		return bgptest.Speaker(t, speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3, GracefulRestartTime: 60, Restarting: restarting}, rs...)
	}
	backend, host := start(backendAddr, false), start(bgptest.Loopback(t), false)
	r := routes.Route{Kind: routes.MACIP, VNI: 7, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", IP: "10.1.0.5", LocalPref: routes.PrefActive, Epoch: 1}
	if err := backend.Sync(context.Background(), routes.Fabric([]routes.Route{r})); err != nil {
		t.Fatal(err)
	}
	want := routes.Fabric([]routes.Route{r})
	synced := func() ([]routes.Route, bool) {
		got, ok, err := host.View(context.Background())
		return got, ok && err == nil
	}
	wait := func(what string, cond func([]routes.Route) bool) {
		t.Helper()
		for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			if got, ok := synced(); ok && cond(got) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("waited for %s", what)
			}
		}
	}
	wait("the routes", func(got []routes.Route) bool { return reflect.DeepEqual(got, want) })
	stop := make(chan struct{})
	wrong := make(chan []routes.Route, 1)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
			if got, ok := synced(); ok && !reflect.DeepEqual(got, want) {
				select {
				case wrong <- got:
				default:
				}
			}
		}
	}()
	if err := first.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	time.Sleep(12 * time.Second) // past the 9 s hold time: the sessions are down
	backend.Close()              // the backend is away too
	startRR(t, addr, backendAddr)
	time.Sleep(8 * time.Second) // the agent reconnects; the backend stays away
	backend = start(backendAddr, false, want...)
	wait("synced again", func([]routes.Route) bool { return true })
	time.Sleep(3 * time.Second)
	close(stop)
	select {
	case got := <-wrong:
		t.Fatalf("while synced the agent's speaker had %+v, want %+v", got, want)
	default:
	}
	r2 := r
	r2.MAC, r2.IP = "02:ec:00:00:00:02", "10.1.0.6"
	if err := backend.Sync(context.Background(), routes.Fabric([]routes.Route{r, r2})); err != nil {
		t.Fatal(err)
	}
	wait("a new route after the restart", func(got []routes.Route) bool { return len(got) == 3 })
}

// --help lists the flags with what they mean, and is no failure.
func TestHelpListsTheFlags(t *testing.T) {
	_, _, err := parseFlags([]string{"--help"})
	if !errors.Is(err, flag.ErrHelp) || !strings.Contains(err.Error(), "The fabric's AS. (default 65000)") {
		t.Errorf("--help: %v", err)
	}
	if code := runMain([]string{"--help"}); code != 0 {
		t.Errorf("--help: exit %d", code)
	}
}
