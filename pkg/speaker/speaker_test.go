// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package speaker_test

import (
	"context"
	"errors"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// startWith starts and connects a speaker of cfg, closed when the test
// ends.
func startWith(t *testing.T, cfg speaker.Config) *speaker.Speaker {
	t.Helper()
	return bgptest.Speaker(t, cfg)
}

func start(t *testing.T, rrAddr, local string) *speaker.Speaker {
	t.Helper()
	return startWith(t, speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{rrAddr}, HoldTime: 9, KeepaliveInterval: 3})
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
		return startWith(t, speaker.Config{
			ASN: asn, RouterID: local, LocalAddress: local, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3,
		})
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

// TestOriginateOnlyImportsNothing: an originate-only speaker (the backend)
// keeps no other originator's paths, so GoBGP's MAC Mobility check sees
// only its own: after a failover in the middle of a live migration the new
// leader adds the source's lower epoch although the old leader's target
// (a higher epoch of the MAC) is still in the fabric.
func TestOriginateOnlyImportsNothing(t *testing.T) {
	old, b := bgptest.Loopback(t), bgptest.Loopback(t)
	_, addr := bgptest.RR(t, old, b)
	oldLeader, host := start(t, addr, old), start(t, addr, bgptest.Loopback(t))
	backend := startWith(t, speaker.Config{
		RouterID: b, LocalAddress: b, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3, OriginateOnly: true,
	})
	ctx := context.Background()

	src, dst := macip("192.0.2.1", 1, routes.PrefActive), macip("192.0.2.2", 2, routes.PrefTarget)
	must(t, oldLeader.Sync(ctx, routes.Fabric([]routes.Route{src, dst})))
	eventually(t, host, routes.Fabric([]routes.Route{src, dst}))
	must(t, backend.Sync(ctx, routes.Fabric([]routes.Route{src, dst})))
	if got, err := backend.Routes(ctx); err != nil || len(got) != 4 {
		t.Fatalf("the originate-only speaker's RIB: %+v, %v; want its own 4 routes only", got, err)
	}
	oldLeader.Abandon()
	time.Sleep(time.Second)
	eventually(t, host, routes.Fabric([]routes.Route{src, dst}))
}

// TestReceiveOnlyOriginatesNothing: a receive-only speaker (a host agent's)
// refuses to originate.
func TestReceiveOnlyOriginatesNothing(t *testing.T) {
	_, addr := bgptest.RR(t, bgptest.Loopback(t))
	a := bgptest.Loopback(t)
	sp := startWith(t, speaker.Config{RouterID: a, LocalAddress: a, RRs: []string{addr}, ReceiveOnly: true})
	if err := sp.Sync(context.Background(), []routes.Route{imet("192.0.2.1")}); err == nil || len(sp.Announced()) != 0 {
		t.Fatalf("a receive-only speaker's Sync: %v, announced %+v", err, sp.Announced())
	}
	if _, err := speaker.Start(context.Background(), speaker.Config{RouterID: a, RRs: []string{addr}, ReceiveOnly: true, OriginateOnly: true}); err == nil {
		t.Fatal("a speaker both receive-only and originate-only was started")
	}
}

// TestAbandonKeepsTheRoutes: Abandon drops the sessions without a
// NOTIFICATION, as a process exit does: the reflector keeps the routes for
// the graceful-restart time. Close tells it, and it drops them at once.
func TestAbandonKeepsTheRoutes(t *testing.T) {
	b := bgptest.Loopback(t)
	r, addr := bgptest.RR(t, b)
	backend, host := start(t, addr, b), start(t, addr, bgptest.Loopback(t))
	ctx := context.Background()
	want := routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive)})
	must(t, backend.Sync(ctx, want))
	eventually(t, host, want)
	backend.Abandon()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if n, err := r.Established(ctx); err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the reflector never saw the abandoned session drop")
		}
	}
	time.Sleep(2 * time.Second)
	if got, _ := host.Routes(ctx); !reflect.DeepEqual(got, want) {
		t.Fatalf("after Abandon the fabric has %+v, want the routes kept: %+v", got, want)
	}

	b2 := bgptest.Loopback(t)
	_, addr2 := bgptest.RR(t, b2)
	backend2, host2 := start(t, addr2, b2), start(t, addr2, bgptest.Loopback(t))
	must(t, backend2.Sync(ctx, want))
	eventually(t, host2, want)
	backend2.Close()
	eventually(t, host2, nil)
}

// TestAFrozenSpeaker: Freeze leaves what the reflectors were sent, and a session
// that comes back gives no route: a frozen leader whose connections broke may have
// missed that another one withdrew them.
func TestAFrozenSpeaker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := bgptest.Loopback(t)
	addr := net.JoinHostPort(bgptest.Loopback(t), strconv.Itoa(int(bgptest.FreePort(t))))
	r := bgptest.RRAt(t, 0, addr, b)
	want := routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive)})
	backend := bgptest.Speaker(t, speaker.Config{RouterID: b, LocalAddress: b, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3, OriginateOnly: true, Restarting: true}, want...)
	host := start(t, addr, bgptest.Loopback(t))
	eventually(t, host, want)
	must(t, backend.Freeze(ctx))
	for frozen := time.Now(); time.Since(frozen) < 4*time.Second; time.Sleep(50 * time.Millisecond) {
		if got, err := host.Routes(ctx); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%v after Freeze the fabric has %+v (%v), want %+v", time.Since(frozen), got, err, want)
		}
	}

	r.Stop()
	bgptest.RRAt(t, 0, addr, b)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		up, err := backend.Connected(ctx)
		synced, herr := host.Synced(ctx)
		if err == nil && herr == nil && up && synced {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the sessions did not come back")
		}
	}
	time.Sleep(time.Second)
	if got, err := host.Routes(ctx); err != nil || len(got) > 0 {
		t.Fatalf("a frozen speaker gave a new session %+v (%v)", got, err)
	}
}

// TestARestartedBackendNeverEmptiesTheFabric: a backend restarts (the
// first one abandoned, as a crash or a lost leadership leaves it) and its
// successor's first Sync is slow (it lists its state from the apiserver
// first). The reflector keeps the old routes until the new backend's
// End-of-RIB, so that End-of-RIB must come only with the routes in: a host
// whose speaker is synced never misses one.
func TestARestartedBackendNeverEmptiesTheFabric(t *testing.T) {
	b := bgptest.Loopback(t)
	r, addr := bgptest.RR(t, b)
	backend, host := start(t, addr, b), start(t, addr, bgptest.Loopback(t))
	ctx := context.Background()
	want := routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive), macip("192.0.2.2", 2, routes.PrefTarget)})
	must(t, backend.Sync(ctx, want))
	eventually(t, host, want)

	var bad, samples atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			if ok, err := host.Synced(ctx); err != nil || !ok {
				continue
			}
			samples.Add(1)
			if got, err := host.Routes(ctx); err == nil && !reflect.DeepEqual(got, want) {
				bad.Add(1)
			}
		}
	}()
	backend.Abandon()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if n, err := r.Established(ctx); err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the reflector never saw the backend's session drop")
		}
	}
	next, err := speaker.Start(ctx, speaker.Config{RouterID: b, LocalAddress: b, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3, Restarting: true, OriginateOnly: true})
	must(t, err)
	t.Cleanup(next.Close)
	time.Sleep(3 * time.Second) // the slow first sync
	must(t, next.Sync(ctx, want))
	must(t, next.Connect(ctx))
	time.Sleep(5 * time.Second)
	close(stop)
	<-sampled
	if bad.Load() > 0 {
		t.Fatalf("%d of %d samples synced with routes missing", bad.Load(), samples.Load())
	}
	t.Logf("%d samples synced, none with routes missing", samples.Load())
}

// TestUpdateTouchesOnlyItsKeys: Update originates and withdraws the routes
// of the keys it is given and leaves every other route as it is; Holds
// answers per key.
func TestUpdateTouchesOnlyItsKeys(t *testing.T) {
	b := bgptest.Loopback(t)
	_, addr := bgptest.RR(t, b)
	backend, host := start(t, addr, b), start(t, addr, bgptest.Loopback(t))
	ctx := context.Background()
	src := macip("192.0.2.1", 1, routes.PrefActive)
	must(t, backend.Sync(ctx, routes.Fabric([]routes.Route{src})))
	dst := macip("192.0.2.2", 2, routes.PrefTarget)
	must(t, backend.Update(ctx, []routes.Route{dst, imet("192.0.2.2")}, nil))
	eventually(t, host, []routes.Route{src, dst, imet("192.0.2.1"), imet("192.0.2.2")})
	if got, ok := backend.Holds(dst.Key()); !ok || got != dst {
		t.Fatalf("Holds(%s) = %+v, %v", dst.Key(), got, ok)
	}
	must(t, backend.Update(ctx, nil, []string{src.Key(), imet("192.0.2.1").Key()}))
	eventually(t, host, []routes.Route{dst, imet("192.0.2.2")})
	if _, ok := backend.Holds(src.Key()); ok {
		t.Fatalf("Holds(%s) after its withdrawal", src.Key())
	}
}

// TestConnectedFollowsTheReflector: a speaker is connected while a session
// to a reflector is up, and keeps what it originates when it goes.
func TestConnectedFollowsTheReflector(t *testing.T) {
	local := bgptest.Loopback(t)
	reflector, addr := bgptest.RR(t, local)
	sp := start(t, addr, local)
	wait := func(want bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			got, err := sp.Connected(context.Background())
			must(t, err)
			if got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("Connected = %v, want %v", got, want)
			}
		}
	}
	wait(true)
	must(t, sp.Sync(context.Background(), routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive)})))
	reflector.Stop()
	wait(false)
	if got := sp.Announced(); len(got) != 2 {
		t.Fatalf("announced %+v after the reflector went, want both routes kept", got)
	}
}

// fromOthers waits until sp can say what the reflectors have from others.
func fromOthers(t *testing.T, sp *speaker.Speaker) []routes.Route {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		got, err := sp.FromOthers(context.Background())
		if err == nil {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("FromOthers: %v", err)
		}
	}
}

// TestALeaderSeesItsPredecessorsRoutes: the reflector shows a new leader the route
// that the previous one left there while the new one announces the same route too,
// whichever of the two is the better one, and until no host has it any more.
func TestALeaderSeesItsPredecessorsRoutes(t *testing.T) {
	low, high := bgptest.Loopback(t), bgptest.Loopback(t)
	low2, high2 := bgptest.Loopback(t), bgptest.Loopback(t)
	for name, at := range map[string][2]string{"the lower address first": {low, high}, "the higher address first": {high2, low2}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			_, addr := bgptest.RR(t, at[0], at[1])
			leader := func(local string) speaker.Config {
				return speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3, GracefulRestartTime: 5, OriginateOnly: true, Restarting: true}
			}
			host := start(t, addr, bgptest.Loopback(t))
			want := macip("192.0.2.1", 1, routes.PrefActive)
			old := bgptest.Speaker(t, leader(at[0]), want)
			eventually(t, host, []routes.Route{want})
			old.Abandon()
			next := bgptest.Speaker(t, leader(at[1]), want)
			if got := fromOthers(t, next); !reflect.DeepEqual(got, []routes.Route{want}) {
				t.Fatalf("from others, before the withdrawal: %+v, want %+v", got, want)
			}
			must(t, next.Update(ctx, nil, []string{want.Key()}))
			for len(fromOthers(t, next)) > 0 {
				time.Sleep(time.Millisecond)
			}
			time.Sleep(time.Second)
			if got, err := host.Routes(ctx); err != nil || len(got) > 0 {
				t.Fatalf("a host has %+v (%v) 1 s after the reflector had nothing from the old leader", got, err)
			}
		})
	}
}

// TestWhatAReflectorCannotSay: FromOthers is an error, not "nothing", without a
// reflector, before the reflector's End-of-RIB, and without ADD-PATH.
func TestWhatAReflectorCannotSay(t *testing.T) {
	ctx := context.Background()
	local := bgptest.Loopback(t)
	// It waits 10 s for the originator that is not there.
	reflector, addr := bgptest.RR(t, local, bgptest.Loopback(t))
	sp, unlisted := start(t, addr, local), start(t, addr, bgptest.Loopback(t))
	connected := func(sp *speaker.Speaker) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if up, err := sp.Connected(ctx); err == nil && up {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("no session")
			}
		}
	}
	connected(sp)
	if _, err := sp.FromOthers(ctx); err == nil || !strings.Contains(err.Error(), "End-of-RIB") {
		t.Fatalf("before the End-of-RIB: %v", err)
	}
	if got := fromOthers(t, sp); len(got) > 0 {
		t.Fatalf("from others: %+v, want none", got)
	}
	connected(unlisted)
	if _, err := unlisted.FromOthers(ctx); err == nil || !strings.Contains(err.Error(), "ADD-PATH") {
		t.Fatalf("without ADD-PATH: %v", err)
	}
	reflector.Stop()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if _, err := sp.FromOthers(ctx); errors.Is(err, speaker.ErrNoReflector) {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("without a reflector: %v", err)
		}
	}
}

// TestALeaderStartsWithAReflectorDown: a reflector that is down does not keep a new
// leader's routes from the other one. Until they are there, the leader cannot say
// what that one has: maybe what a previous process left at this address.
func TestALeaderStartsWithAReflectorDown(t *testing.T) {
	local := bgptest.Loopback(t)
	_, addr := bgptest.RR(t, local)
	host := start(t, addr, bgptest.Loopback(t))
	leader := func(rrs ...string) speaker.Config {
		return speaker.Config{RouterID: local, LocalAddress: local, RRs: rrs, HoldTime: 9, KeepaliveInterval: 3, GracefulRestartTime: 60, OriginateOnly: true, Restarting: true}
	}
	gone, kept := macip("192.0.2.1", 1, routes.PrefActive), macip("192.0.2.2", 2, routes.PrefActive)
	old := bgptest.Speaker(t, leader(addr), gone, kept)
	eventually(t, host, []routes.Route{gone, kept})
	old.Abandon()
	next := bgptest.Speaker(t, leader(addr, net.JoinHostPort(bgptest.Loopback(t), "9")), kept)
	fromOthers(t, next)
	time.Sleep(time.Second)
	if got, err := host.Routes(context.Background()); err != nil || !reflect.DeepEqual(got, []routes.Route{kept}) {
		t.Fatalf("a host has %+v (%v) after the leader could say, want %+v", got, err, kept)
	}
}
