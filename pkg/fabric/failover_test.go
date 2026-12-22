// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// fabricSpeakers starts a reflector whose originators are the old leader's
// and the backend's addresses, and returns a speaker config for each and a
// receiving host's speaker.
func fabricSpeakers(t *testing.T) (oldLeader, backend speaker.Config, host *speaker.Speaker) {
	t.Helper()
	o, b := bgptest.Loopback(t), bgptest.Loopback(t)
	_, addr := bgptest.RR(t, o, b)
	cfg := func(a string) speaker.Config {
		return speaker.Config{RouterID: a, LocalAddress: a, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3}
	}
	h := bgptest.Loopback(t)
	return cfg(o), cfg(b), bgptest.Speaker(t, cfg(h))
}

// holds waits until sp's RIB has r.
func holds(t *testing.T, sp *speaker.Speaker, r routes.Route) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if got, err := sp.Routes(context.Background()); err == nil && slices.Contains(got, r) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%+v never arrived", r)
		}
	}
}

// TestNewSurvivesAFailoverDuringAMigration: the leader dies between a
// migration target's Commit and the Promote; the reflector keeps its routes
// (graceful restart) and reflects them to the new leader's speaker, the
// target at a higher MAC Mobility sequence number than the source. The new
// leader's backend starts all the same; with an originate-only speaker (the
// controller's) it originates every route, and it serves the Promote.
func TestNewSurvivesAFailoverDuringAMigration(t *testing.T) {
	oldCfg, newCfg, host := fabricSpeakers(t)
	ctx := context.Background()
	store := NewMemoryStore()
	old, err := New(ctx, Config{Store: store, Originator: bgptest.Speaker(t, oldCfg)})
	must(t, err)
	must(t, commit(old, "a1", 1, active, nodeA))
	must(t, commit(old, "a2", 2, target, nodeB))
	src, dst := route(nodeA, 1, routes.PrefActive), route(nodeB, 2, routes.PrefTarget)
	waitRoutes(t, host, routes.Fabric([]routes.Route{src, dst}))

	// A speaker that imports, as the backend's did: its RIB has the old
	// leader's routes, and GoBGP refuses any local route of their MAC
	// below their highest sequence number plus one: both are refused, but
	// New serves.
	importing := bgptest.Speaker(t, newCfg)
	holds(t, importing, dst)
	b, err := New(ctx, Config{Store: store, Originator: importing})
	if err != nil {
		t.Fatalf("New after a failover in a migration: %v", err)
	}
	if got := importing.Announced(); slices.Contains(got, dst) || slices.Contains(got, src) {
		t.Fatalf("announced %+v: want the source and the target refused", got)
	}
	// The source's route is not held: its Commit says so.
	if err := commit(b, "a1", 1, active, nodeA); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit of the refused source: %v, want Unavailable", err)
	}
	importing.Abandon()

	// The controller's speaker is originate-only: every route goes out.
	cfg := newCfg
	cfg.OriginateOnly, cfg.Restarting = true, true
	sp, err := speaker.Start(ctx, cfg)
	must(t, err)
	t.Cleanup(sp.Close)
	b, err = New(ctx, Config{Store: store, Originator: sp})
	must(t, err)
	must(t, sp.Connect(ctx))
	if got, want := sp.Announced(), routes.Fabric([]routes.Route{src, dst}); !slices.Equal(got, want) {
		t.Fatalf("announced %+v, want %+v", got, want)
	}
	_, err = b.Promote(ctx, &networkruntimev1alpha1.PromoteRequest{AttachmentId: "a2", Subject: subj, Epoch: 2})
	must(t, err)
	if got, want := sp.Announced(), routes.Fabric([]routes.Route{route(nodeB, 2, routes.PrefActive)}); !slices.Equal(got, want) {
		t.Fatalf("after Promote announced %+v, want %+v", got, want)
	}
}

// TestFenceIsEnforcedWhileAnAddIsRefused: another originator injected a
// route of subject m2's MAC at a high MAC Mobility sequence number, so
// m2's route is refused by a speaker that imports it. A Fence of m1 still
// withdraws m1's route and is enforced; m2's Commit is Unavailable for as
// long as its route is refused, retries included.
func TestFenceIsEnforcedWhileAnAddIsRefused(t *testing.T) {
	injectorCfg, backendCfg, host := fabricSpeakers(t)
	ctx := context.Background()
	mac2 := "02:ec:00:00:00:02"
	injected := routes.Route{Kind: routes.MACIP, VNI: 10001, Node: "192.0.2.9", MAC: mac2, IP: "10.10.0.3", LocalPref: routes.PrefActive, Epoch: 1000}
	bgptest.Speaker(t, injectorCfg, injected)
	sp := bgptest.Speaker(t, backendCfg)
	holds(t, sp, injected)
	b, err := New(ctx, Config{Store: NewMemoryStore(), Originator: sp})
	must(t, err)

	must(t, commit(b, "a1", 1, active, nodeA))
	r1 := route(nodeA, 1, routes.PrefActive)
	holds(t, host, r1)
	m2 := &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	ctx2 := evpncontext.Context{VNI: 10001, MAC: mac2, IP: "10.10.0.3", PrefixLen: 24, MTU: 1450}.Encode()
	for i := range 2 {
		_, err := b.Commit(ctx, &networkruntimev1alpha1.CommitRequest{AttachmentId: "o1", Subject: m2, Epoch: 1, Mode: active, Context: ctx2, Binding: bindingOf(nodeB, mac2)})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("Commit #%d of the refused route: %v, want Unavailable", i+1, err)
		}
	}
	_, err = b.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	if err != nil {
		t.Fatalf("Fence of m1 while m2's add is refused: %v", err)
	}
	if slices.Contains(sp.Announced(), r1) {
		t.Fatal("the fenced route is still announced")
	}
	// m2's IMET goes out: only its MAC/IP route is refused.
	waitRoutes(t, host, routes.Sorted([]routes.Route{injected, {Kind: routes.IMET, VNI: 10001, Node: nodeB}}))
}
