// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package speaker_test

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

func start(t *testing.T, rrAddr, local string) *speaker.Speaker {
	t.Helper()
	sp, err := speaker.Start(context.Background(), speaker.Config{
		RouterID: local, LocalAddress: local, RRs: []string{rrAddr}, HoldTime: 9, KeepaliveInterval: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.Close)
	return sp
}

// eventually waits until the receiver's routes are want.
func eventually(t *testing.T, sp *speaker.Speaker, want []routes.Route) {
	t.Helper()
	want = routes.Sorted(want)
	var got []routes.Route
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		var err error
		if got, err = sp.Routes(context.Background()); err == nil && reflect.DeepEqual(got, want) {
			return
		}
	}
	t.Fatalf("received routes:\n %+v\nwant:\n %+v", got, want)
}

func macip(node string, epoch, pref uint32) routes.Route {
	return routes.Route{Kind: routes.MACIP, VNI: 10001, Node: node, MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", LocalPref: pref, Epoch: epoch}
}

func imet(node string) routes.Route { return routes.Route{Kind: routes.IMET, VNI: 10001, Node: node} }

// TestOriginateReflectReceive: what the backend originates reaches a
// receive-only speaker through the reflector; a migration target's route
// coexists with its source's; Promote re-originates the target at the
// active preference and withdraws the source; a repeated Sync of an
// unchanged source below its target's epoch is no error.
func TestOriginateReflectReceive(t *testing.T) {
	b := bgptest.Loopback(t)
	_, addr := bgptest.RR(t, b)
	backend, host := start(t, addr, b), start(t, addr, bgptest.Loopback(t))
	ctx := context.Background()

	src := macip("192.0.2.1", 1, routes.PrefActive)
	must(t, backend.Sync(ctx, routes.Fabric([]routes.Route{src})))
	eventually(t, host, []routes.Route{src, imet("192.0.2.1")})

	dst := macip("192.0.2.2", 2, routes.PrefTarget)
	dual := routes.Fabric([]routes.Route{src, dst})
	must(t, backend.Sync(ctx, dual))
	must(t, backend.Sync(ctx, dual)) // unchanged: nothing is re-added
	eventually(t, host, []routes.Route{src, dst, imet("192.0.2.1"), imet("192.0.2.2")})

	promoted := macip("192.0.2.2", 2, routes.PrefActive)
	must(t, backend.Sync(ctx, routes.Fabric([]routes.Route{promoted})))
	eventually(t, host, []routes.Route{promoted, imet("192.0.2.2")})
	if got := backend.Announced(); len(got) != 2 {
		t.Fatalf("Announced = %+v, want the promoted route and its IMET", got)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if ok, err := host.Synced(ctx); err == nil && ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never Synced: a session to the reflector with its End-of-RIB")
		}
	}

	must(t, backend.Sync(ctx, nil))
	eventually(t, host, nil)
}

// TestWatchFires: a receiver's Watch callback runs when routes change.
func TestWatchFires(t *testing.T) {
	b := bgptest.Loopback(t)
	_, addr := bgptest.RR(t, b)
	backend, host := start(t, addr, b), start(t, addr, bgptest.Loopback(t))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fired := make(chan struct{}, 100)
	must(t, host.Watch(ctx, func() {
		select {
		case fired <- struct{}{}:
		default:
		}
	}))
	must(t, backend.Sync(ctx, routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive)})))
	eventually(t, host, []routes.Route{macip("192.0.2.1", 1, routes.PrefActive), imet("192.0.2.1")})
	select {
	case <-fired:
	case <-time.After(10 * time.Second):
		t.Fatal("Watch never fired")
	}
}

func TestStartRejectsABadReflector(t *testing.T) {
	if _, err := speaker.Start(context.Background(), speaker.Config{RouterID: "127.0.0.9", RRs: []string{"rr.example:179"}}); err == nil {
		t.Fatal("a reflector by name was accepted")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// TestFourOctetAS: a fabric in a four-octet AS (above 65535) carries its
// routes: the route target is four-octet AS specific.
func TestFourOctetAS(t *testing.T) {
	const asn = 4200000001
	b := bgptest.Loopback(t)
	_, addr := bgptest.RRWithAS(t, asn, b)
	startAS := func(local string) *speaker.Speaker {
		sp, err := speaker.Start(context.Background(), speaker.Config{
			ASN: asn, RouterID: local, LocalAddress: local, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sp.Close)
		return sp
	}
	backend, host := startAS(b), startAS(bgptest.Loopback(t))
	r := macip("192.0.2.1", 1, routes.PrefActive)
	must(t, backend.Sync(context.Background(), routes.Fabric([]routes.Route{r})))
	eventually(t, host, []routes.Route{r, imet("192.0.2.1")})
}

// received waits until sp has received r from another originator.
func received(t *testing.T, sp *speaker.Speaker, r routes.Route) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		got, err := sp.Routes(context.Background())
		if err == nil && slices.Contains(got, r) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%+v never arrived (have %+v)", r, got)
		}
	}
}

// TestSyncContinuesPastARefusedAdd: a speaker that received another
// originator's route of a MAC at a higher MAC Mobility sequence number
// (the old leader's migration target after a failover, or an injected
// route) cannot add that MAC's lower epoch: GoBGP refuses it. Sync still
// withdraws what is no longer desired and adds every other route, and
// reports the refused one.
func TestSyncContinuesPastARefusedAdd(t *testing.T) {
	old, b := bgptest.Loopback(t), bgptest.Loopback(t)
	_, addr := bgptest.RR(t, old, b)
	oldLeader, backend, host := start(t, addr, old), start(t, addr, b), start(t, addr, bgptest.Loopback(t))
	ctx := context.Background()

	high := macip("192.0.2.2", 5, routes.PrefTarget)
	must(t, oldLeader.Sync(ctx, []routes.Route{high}))
	received(t, backend, high)

	gone := routes.Route{Kind: routes.MACIP, VNI: 10001, Node: "192.0.2.3", MAC: "02:ec:00:00:00:03", IP: "10.10.0.3", LocalPref: routes.PrefActive, Epoch: 1}
	must(t, backend.Sync(ctx, []routes.Route{gone}))
	eventually(t, host, []routes.Route{high, gone})

	refused := macip("192.0.2.1", 1, routes.PrefActive)
	other := routes.Route{Kind: routes.MACIP, VNI: 10001, Node: "192.0.2.1", MAC: "02:ec:00:00:00:04", IP: "10.10.0.4", LocalPref: routes.PrefActive, Epoch: 1}
	err := backend.Sync(ctx, []routes.Route{refused, other, imet("192.0.2.1")})
	if err == nil || !strings.Contains(err.Error(), refused.Key()) {
		t.Fatalf("Sync = %v, want the refused %s reported", err, refused.Key())
	}
	if got, want := backend.Announced(), routes.Sorted([]routes.Route{other, imet("192.0.2.1")}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Announced = %+v, want %+v: the withdrawal and the other adds happen anyway", got, want)
	}
	eventually(t, host, []routes.Route{high, other, imet("192.0.2.1")})
}
