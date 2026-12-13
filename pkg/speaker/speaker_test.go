// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package speaker_test

import (
	"context"
	"reflect"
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
