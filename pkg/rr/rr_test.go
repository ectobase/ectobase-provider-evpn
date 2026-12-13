// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rr_test

import (
	"context"
	"net"
	"net/netip"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// start runs a reflector of cfg (Clients 127.0.0.0/8, short timers) on a
// free port of 127.0.0.1.
func start(t *testing.T, cfg rr.Config) (*rr.RR, string) {
	t.Helper()
	port := bgptest.FreePort(t)
	cfg.RouterID, cfg.ListenAddresses, cfg.Port = "10.255.255.254", []string{"127.0.0.1"}, port
	cfg.Clients = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	cfg.HoldTime, cfg.KeepaliveInterval, cfg.DeferralTime = 9, 3, 10
	r, err := rr.Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	return r, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
}

func speakerCfg(addr, local string) speaker.Config {
	return speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3}
}

func eventually(t *testing.T, sp *speaker.Speaker, want []routes.Route) {
	t.Helper()
	var got []routes.Route
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if got, _ = sp.Routes(context.Background()); reflect.DeepEqual(got, want) {
			return
		}
	}
	t.Fatalf("routes %+v, want %+v", got, want)
}

// established waits until the reflector has n established sessions, and
// checks that it still has n a moment later.
func established(t *testing.T, r *rr.RR, n int) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if got, err := r.Established(context.Background()); err == nil && got == n {
			break
		}
		if time.Now().After(deadline) {
			got, _ := r.Established(context.Background())
			t.Fatalf("%d established sessions, want %d", got, n)
		}
	}
	time.Sleep(3 * time.Second)
	if got, _ := r.Established(context.Background()); got != n {
		t.Fatalf("%d established sessions, want %d", got, n)
	}
}

var (
	origin = routes.Route{Kind: routes.MACIP, VNI: 10001, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", LocalPref: routes.PrefActive, Epoch: 1}
	forged = routes.Route{Kind: routes.MACIP, VNI: 10001, Node: "192.0.2.66", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", LocalPref: routes.PrefActive, Epoch: 99}
)

// TestClientsCannotInject: the reflector takes routes from its originators
// only; a client (a host, maybe compromised) that originates has its
// routes rejected: no other client receives them.
func TestClientsCannotInject(t *testing.T) {
	o := bgptest.Loopback(t)
	_, addr := start(t, rr.Config{Originators: []netip.Addr{netip.MustParseAddr(o)}})
	bgptest.Speaker(t, speakerCfg(addr, o), routes.Fabric([]routes.Route{origin})...)
	bgptest.Speaker(t, speakerCfg(addr, bgptest.Loopback(t)), routes.Fabric([]routes.Route{forged})...)
	host := bgptest.Speaker(t, speakerCfg(addr, bgptest.Loopback(t)))
	eventually(t, host, routes.Fabric([]routes.Route{origin}))
	time.Sleep(2 * time.Second)
	eventually(t, host, routes.Fabric([]routes.Route{origin}))
}

// TestPassword: with a password (TCP-MD5) the reflector has sessions only
// with speakers that have it, originators and clients alike.
func TestPassword(t *testing.T) {
	o := bgptest.Loopback(t)
	r, addr := start(t, rr.Config{Originators: []netip.Addr{netip.MustParseAddr(o)}, Password: "s3cret"})
	withPassword := func(cfg speaker.Config, pw string) speaker.Config { cfg.Password = pw; return cfg }
	bgptest.Speaker(t, withPassword(speakerCfg(addr, o), "s3cret"), routes.Fabric([]routes.Route{origin})...)
	host := bgptest.Speaker(t, withPassword(speakerCfg(addr, bgptest.Loopback(t)), "s3cret"))
	eventually(t, host, routes.Fabric([]routes.Route{origin}))
	bgptest.Speaker(t, withPassword(speakerCfg(addr, bgptest.Loopback(t)), "wrong"))
	bgptest.Speaker(t, speakerCfg(addr, bgptest.Loopback(t)))
	established(t, r, 2)
}

// TestTTLSecurity: with GTSM the reflector takes sessions only from
// speakers whose packets arrive with a TTL of at least 256 minus its hops
// (on the loopback: speakers that send with TTL 255, i.e. use it too).
func TestTTLSecurity(t *testing.T) {
	o := bgptest.Loopback(t)
	r, addr := start(t, rr.Config{Originators: []netip.Addr{netip.MustParseAddr(o)}, TTLSecurityHops: 1})
	gtsm := func(cfg speaker.Config) speaker.Config { cfg.TTLSecurityHops = 1; return cfg }
	bgptest.Speaker(t, gtsm(speakerCfg(addr, o)), routes.Fabric([]routes.Route{origin})...)
	host := bgptest.Speaker(t, gtsm(speakerCfg(addr, bgptest.Loopback(t))))
	eventually(t, host, routes.Fabric([]routes.Route{origin}))
	bgptest.Speaker(t, speakerCfg(addr, bgptest.Loopback(t)))
	established(t, r, 2)
}

// TestOriginatorPassword (re-review m2): the originators (static peers)
// have their own password, which the clients never learn: an originator
// with the clients' password gets no session, nor does a client with the
// originators'.
func TestOriginatorPassword(t *testing.T) {
	o1, o2 := bgptest.Loopback(t), bgptest.Loopback(t)
	r, addr := start(t, rr.Config{Originators: []netip.Addr{netip.MustParseAddr(o1), netip.MustParseAddr(o2)}, Password: "clients", OriginatorPassword: "originators"})
	withPassword := func(cfg speaker.Config, pw string) speaker.Config { cfg.Password = pw; return cfg }
	bgptest.Speaker(t, withPassword(speakerCfg(addr, o1), "clients"), routes.Fabric([]routes.Route{forged})...)
	bgptest.Speaker(t, withPassword(speakerCfg(addr, o2), "originators"), routes.Fabric([]routes.Route{origin})...)
	host := bgptest.Speaker(t, withPassword(speakerCfg(addr, bgptest.Loopback(t)), "clients"))
	eventually(t, host, routes.Fabric([]routes.Route{origin}))
	bgptest.Speaker(t, withPassword(speakerCfg(addr, bgptest.Loopback(t)), "originators"))
	established(t, r, 2)
	eventually(t, host, routes.Fabric([]routes.Route{origin}))
}
