// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package bgptest runs a route reflector in-process for tests, on the
// loopback, and hands out loopback addresses for its clients: GoBGP tells
// peers apart by address, so each speaker of a test binds its own
// 127.0.0.<n>.
package bgptest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// next is the last loopback address handed out: 127.0.0.<next>.
var next atomic.Uint32

func init() { next.Store(1) }

// Loopback returns a loopback address no other caller in the process got:
// 127.0.0.2, 127.0.0.3, … (127.0.0.1 is the reflector's).
func Loopback(t testing.TB) string {
	n := next.Add(1)
	if n > 254 {
		t.Fatal("bgptest: out of loopback addresses")
	}
	return fmt.Sprintf("127.0.0.%d", n)
}

// FreePort returns a TCP port free on 127.0.0.1 a moment ago.
func FreePort(t testing.TB) int32 {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return int32(l.Addr().(*net.TCPAddr).Port)
}

// RR starts a route reflector on 127.0.0.1 and a free port, for clients
// anywhere in 127.0.0.0/8 and the backends at originators (addresses from
// Loopback), with short timers (hold 9 s) and a deferral of 10 s; it is
// stopped when the test ends. It returns the reflector and its address as
// host:port, which speaker.Config.RRs takes. After its start it sends
// nothing until each originator connected and sent its End-of-RIB.
func RR(t testing.TB, originators ...string) (*rr.RR, string) {
	t.Helper()
	return RRWithAS(t, 0, originators...)
}

// RRWithAS is RR in the fabric AS asn (0: rr.DefaultASN).
func RRWithAS(t testing.TB, asn uint32, originators ...string) (*rr.RR, string) {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(FreePort(t))))
	return RRAt(t, asn, addr, originators...), addr
}

// RRAt is RRWithAS at addr, host:port: a stopped one's, to start it again.
func RRAt(t testing.TB, asn uint32, addr string, originators ...string) *rr.RR {
	t.Helper()
	at := netip.MustParseAddrPort(addr)
	var orig []netip.Addr
	for _, o := range originators {
		orig = append(orig, netip.MustParseAddr(o))
	}
	r, err := rr.Start(context.Background(), rr.Config{
		ASN: asn, RouterID: "10.255.255.254", ListenAddresses: []string{at.Addr().String()}, Port: int32(at.Port()),
		Clients:     []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
		Originators: orig,
		HoldTime:    9, KeepaliveInterval: 3, DeferralTime: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	return r
}

// Speaker starts a speaker of cfg, syncs routes (if any) and connects it;
// it is closed when the test ends.
func Speaker(t testing.TB, cfg speaker.Config, routes ...routes.Route) *speaker.Speaker {
	t.Helper()
	sp, err := speaker.Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.Close)
	if len(routes) > 0 {
		if err := sp.Sync(context.Background(), routes); err != nil {
			t.Fatal(err)
		}
	}
	if err := sp.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	return sp
}
