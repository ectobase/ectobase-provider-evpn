// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package speaker

import (
	"context"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	api "github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/pkg/apiutil"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
)

// envReflector makes the test binary a route reflector until it is
// killed: address,port,originator.
const envReflector = "ECTOBASE_EVPN_TEST_REFLECTOR"

func TestMain(m *testing.M) {
	if v := os.Getenv(envReflector); v != "" {
		f := strings.Split(v, ",")
		port, _ := strconv.Atoi(f[1])
		if _, err := startReflector(f[0], int32(port), f[2]); err != nil {
			os.Exit(1)
		}
		select {}
	}
	os.Exit(m.Run())
}

func startReflector(addr string, port int32, originator string) (*rr.RR, error) {
	return rr.Start(context.Background(), rr.Config{
		RouterID: addr, ListenAddresses: []string{addr}, Port: port,
		Clients: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, Originators: []netip.Addr{netip.MustParseAddr(originator)},
		HoldTime: 9, KeepaliveInterval: 3, DeferralTime: 10,
	})
}

func freePort(t *testing.T, addr string) int32 {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(addr, "0"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return int32(l.Addr().(*net.TCPAddr).Port)
}

// paths calls fn for each path of the speaker's RIB, parsed.
func (sp *Speaker) paths(fn func(r routes.Route, stale bool)) error {
	return sp.s.ListPath(apiutil.ListPathRequest{TableType: api.TableType_TABLE_TYPE_GLOBAL, Family: bgp.RF_EVPN}, func(_ bgp.NLRI, ps []*apiutil.Path) {
		for _, p := range ps {
			if r, ok := routes.Parse(p, sp.asn); ok {
				fn(r, p.Stale)
			}
		}
	})
}

// TestADeadReflectorsStaleRoutesAreIgnored: a host peers with two
// reflectors; one dies (no NOTIFICATION: the host keeps its routes as
// stale for the graceful-restart time). A route the backend then
// withdraws leaves the host's Routes at once, since the other reflector
// keeps the host synced: it does not linger as the dead reflector's stale
// copy (which kept an FDB entry to a fenced host).
func TestADeadReflectorsStaleRoutesAreIgnored(t *testing.T) {
	const addr1, addr2, b, h = "127.0.1.1", "127.0.1.2", "127.0.1.10", "127.0.1.11"
	ctx := context.Background()
	port1, port2 := freePort(t, addr1), freePort(t, addr2)
	r1, err := startReflector(addr1, port1, b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r1.Stop)
	child := exec.Command(os.Args[0], "-test.run=^$")
	child.Env = append(os.Environ(), envReflector+"="+addr2+","+strconv.Itoa(int(port2))+","+b)
	child.Stdout, child.Stderr = os.Stderr, os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	rrs := []string{net.JoinHostPort(addr1, strconv.Itoa(int(port1))), net.JoinHostPort(addr2, strconv.Itoa(int(port2)))}
	x := routes.Route{Kind: routes.MACIP, VNI: 10001, Node: "192.0.2.2", MAC: "02:ec:00:00:00:02", IP: "10.10.0.2", LocalPref: routes.PrefActive, Epoch: 1}
	backend, err := Start(ctx, Config{RouterID: b, LocalAddress: b, RRs: rrs, OriginateOnly: true, HoldTime: 9, KeepaliveInterval: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(backend.Close)
	if err := backend.Sync(ctx, []routes.Route{x}); err != nil {
		t.Fatal(err)
	}
	host, err := Start(ctx, Config{RouterID: h, LocalAddress: h, RRs: rrs, ReceiveOnly: true, HoldTime: 9, KeepaliveInterval: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(host.Close)
	for _, sp := range []*Speaker{backend, host} {
		if err := sp.Connect(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 30*time.Second, "x from both reflectors", func() bool {
		n := 0
		_ = host.paths(func(r routes.Route, _ bool) {
			if r == x {
				n++
			}
		})
		return n == 2
	})
	_ = child.Process.Kill()
	_ = child.Wait()
	waitFor(t, 15*time.Second, "the dead reflector's copy of x stale", func() bool {
		stale := false
		_ = host.paths(func(r routes.Route, s bool) { stale = stale || (r == x && s) })
		return stale
	})
	if err := backend.Sync(ctx, nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "x gone from the host's routes", func() bool {
		synced, _ := host.Synced(ctx)
		rs, _ := host.Routes(ctx)
		return synced && !slices.Contains(rs, x)
	})
}

func waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(d); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("waited %v for %s", d, what)
		}
	}
}
