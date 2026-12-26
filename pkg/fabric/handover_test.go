// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// TestAFenceWaitsForThePreviousLeadersRoute: the leader goes without a word and the
// next one fences the holder. While the reflector keeps the old leader's route, the
// Fence is not OK, whichever leader's route the reflector preferred; once it is OK,
// no host has the route. A process that starts again at the same address waits for
// nothing: its End-of-RIB ends what the reflector kept.
func TestAFenceWaitsForThePreviousLeadersRoute(t *testing.T) {
	const kept = 15 * time.Second
	low, high := bgptest.Loopback(t), bgptest.Loopback(t)
	low2, high2 := bgptest.Loopback(t), bgptest.Loopback(t)
	same := bgptest.Loopback(t)
	for name, tt := range map[string]struct {
		from, to string
		waits    bool
	}{
		"to a higher address": {low, high, true},
		"to a lower address":  {high2, low2, true},
		"at the same address": {same, same, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			_, addr := bgptest.RR(t, slices.Compact([]string{tt.from, tt.to})...)
			store := NewMemoryStore()
			lead := func(local string) (*Backend, *speaker.Speaker) {
				sp, err := speaker.Start(ctx, speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3,
					GracefulRestartTime: uint32(kept / time.Second), OriginateOnly: true, Restarting: true})
				must(t, err)
				t.Cleanup(sp.Close)
				b, err := New(ctx, Config{Store: store, Originator: sp})
				must(t, err)
				must(t, sp.Connect(ctx))
				return b, sp
			}
			hostAddr := bgptest.Loopback(t)
			host := bgptest.Speaker(t, speaker.Config{RouterID: hostAddr, LocalAddress: hostAddr, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3})
			old, oldSpeaker := lead(tt.from)
			m1, m2 := runs("m1", "01"), runs("m2", "02")
			given(t, old, m1, m2)
			must(t, m1.commit(old, 11, hostA, nodeA))
			must(t, m2.commit(old, 11, hostB, nodeB))
			holds(t, host, m1.route(11, nodeA))
			holds(t, host, m2.route(11, nodeB))
			oldSpeaker.Abandon()
			gone := time.Now()

			b, sp := lead(tt.to)
			for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				if _, err := sp.FromOthers(ctx); err == nil {
					break
				} else if time.Now().After(deadline) {
					t.Fatalf("the reflector never said what it has: %v", err)
				}
			}
			refusals := 0
			for {
				err := m1.fence(b, 11)
				if err == nil {
					break
				}
				if refusals++; status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "graceful-restart time") {
					t.Fatalf("Fence: %v, want Unavailable for the old leader's route", err)
				}
				if time.Since(gone) > kept+15*time.Second {
					t.Fatalf("Fence, %v after the old leader went: %v", time.Since(gone), err)
				}
				time.Sleep(time.Millisecond)
			}
			took := time.Since(gone)
			t.Logf("OK %v after the old leader went, after %d refusals", took, refusals)
			if tt.waits != (refusals > 0) || tt.waits != (took > kept-time.Second) {
				t.Errorf("waits: want %v", tt.waits)
			}
			// The hosts take the withdrawal from the reflector, as the leader did.
			time.Sleep(500 * time.Millisecond)
			waitRoutes(t, host, routes.Sorted([]routes.Route{m2.route(11, nodeB), {Kind: routes.IMET, VNI: 10001, Node: nodeB}}))
		})
	}
}

// TestWhichRouteAFenceWaitsFor: a route of the subject at or below the fenced
// epoch that a reflector has from a previous leader, and no other. The Fence is
// recorded all the same, and repeated it writes nothing.
func TestWhichRouteAFenceWaitsFor(t *testing.T) {
	imet := routes.Route{Kind: routes.IMET, VNI: 10001, Node: nodeA}
	m1, m2 := runs("m1", "01"), runs("m2", "02")
	for name, tt := range map[string]struct {
		others  []routes.Route
		unknown error
		waits   bool
	}{
		"its route":                      {others: []routes.Route{m2.route(11, nodeA), m1.route(12, nodeA)}, waits: true},
		"its route at an older epoch":    {others: []routes.Route{m1.route(11, nodeB)}, waits: true},
		"its route at a newer epoch":     {others: []routes.Route{m1.route(13, nodeA)}},
		"another subject's, the flood's": {others: []routes.Route{m2.route(11, nodeA), imet}},
		"a reflector that cannot say":    {unknown: errors.New("no End-of-RIB"), waits: true},
	} {
		t.Run(name, func(t *testing.T) {
			b, st, rec := newBackend(t)
			given(t, b, m1)
			must(t, m1.commit(b, 11, hostB, nodeB))
			must(t, m1.fence(b, 11)) // and never withdrawn: the entry stays
			must(t, m1.commit(b, 12, hostA, nodeA))
			puts := st.puts
			rec.others, rec.unknown = tt.others, tt.unknown
			for range 2 {
				if err := m1.fence(b, 12); tt.waits {
					refused(t, "Fence", err, "", codes.Unavailable)
				} else {
					must(t, err)
				}
				expectRoutes(t, rec)
			}
			refused(t, "the fenced epoch's Commit", m1.commit(b, 12, hostA, nodeA), eristatus.ReasonFenced, 0)
			rec.others, rec.unknown = nil, nil
			must(t, m1.fence(b, 12))
			if st.puts != puts+1 {
				t.Errorf("%d writes, want one", st.puts-puts)
			}
		})
	}
}

// TestADelegationEndsWithoutThePreviousLeadersRoutes: a cell's Fence, and central's
// release of the whole range, wait too, also for an epoch that the cell had
// withdrawn: its attachment stays on record until the reflectors let go of the
// route. The cell is told nothing of the reflectors.
func TestADelegationEndsWithoutThePreviousLeadersRoutes(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, m1InA.give(b))
	assessFor(t, b, m1InA.cell, targetOf(hostA, nodeA), targetOf(hostB, nodeB))
	must(t, m1InA.commit(b, 11, hostA, nodeA))
	rec.others = []routes.Route{m1InA.route(11, nodeA)}
	must(t, m1InA.withdraw(b, 11))
	for e := int64(12); e < 14; e++ {
		must(t, m1InA.commit(b, e, hostB, nodeB))
		must(t, m1InA.withdraw(b, e))
	}
	if s := stored(t, st); len(s.Attachments) != 2 {
		t.Fatalf("attachments %v, want those of epoch 13, just withdrawn, and of 11, whose route is there", s.Attachments)
	}
	refused(t, "the cell's Fence", m1InA.fence(b, 13), "", codes.Unavailable)
	rec.unknown = errors.New("reflector 192.0.2.250")
	err := m1InA.fence(b, 13)
	refused(t, "the cell's Fence, the reflector silent", err, "", codes.Unavailable)
	if strings.Contains(err.Error(), "192.0.2.250") {
		t.Errorf("the cell is told %v", err)
	}
	rec.unknown = nil
	refused(t, "central's release", m1InA.release(b), "", codes.Unavailable)
	rec.others = nil
	must(t, m1InA.release(b))
	must(t, m1InA.release(b))
}
