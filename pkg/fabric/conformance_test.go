// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/eritest"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// realBackend runs the backend as the controller does: FabricSubjects in an
// apiserver, a speaker peering with an in-process route reflector. It
// returns the backend, its store, and a receive-only speaker on the same
// reflector.
func realBackend(t *testing.T) (*Backend, *CRDStore, *speaker.Speaker) {
	t.Helper()
	c, _ := kubetest.Start(t)
	store := &CRDStore{Client: c, Namespace: kubetest.Namespace(t, c)}
	backendAddr := bgptest.Loopback(t)
	_, rrAddr := bgptest.RR(t, backendAddr)
	start := func(local string) *speaker.Speaker {
		return bgptest.Speaker(t, speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{rrAddr}, HoldTime: 9, KeepaliveInterval: 3})
	}
	sp := start(backendAddr)
	b, err := New(context.Background(), Config{Store: store, Originator: sp})
	if err != nil {
		t.Fatal(err)
	}
	// A Fence is enforced only with a reflector connected.
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if up, err := sp.Connected(context.Background()); err != nil || time.Now().After(deadline) {
			t.Fatalf("no session to the reflector: %v", err)
		} else if up {
			break
		}
	}
	return b, store, start(bgptest.Loopback(t))
}

// TestNetworkRuntimeConformance runs core's NetworkRuntime suite against
// the real backend, with delegation and without.
func TestNetworkRuntimeConformance(t *testing.T) {
	for name, delegation := range map[string]bool{"delegation": true, "no delegation": false} {
		t.Run(name, func(t *testing.T) {
			b, store, _ := realBackend(t)
			cfg := b.cfg
			cfg.Delegation = delegation
			// Another process: it reads what the last one stored, and draws a
			// leader token above its.
			start := func(t *testing.T) grpc.ClientConnInterface {
				next := *store
				next.LeaderToken++
				store, cfg.Store = &next, &next
				b, err := New(context.Background(), cfg)
				must(t, err)
				return eritest.Serve(t, b.Register)
			}
			conn := &endpoint{start(t)}
			conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{
				Dial:          func(*testing.T) grpc.ClientConnInterface { return conn },
				NewContext:    func(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte { return contextOf(s).Encode() },
				SourceBinding: func(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte { return bindingOf(nodeA, contextOf(s).MAC) },
				TargetBinding: func(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte { return bindingOf(nodeB, contextOf(s).MAC) },
				BindingAt: func(_ *testing.T, s *corev1alpha1.NetworkSubject, address string) []byte {
					return bindingOf(address, contextOf(s).MAC)
				},
				MaxEpoch: math.MaxUint32,
				// The server outlives the row that restarts it.
				Restart:     func(*testing.T) { conn.ClientConnInterface = start(t) },
				CallTimeout: 30 * time.Second,
			})
		})
	}
}

// endpoint is the backend's address: a client dialled before a restart reaches the
// new process. Core asks about every host, with its addresses, before central
// commits there, and the suite about a cell's hosts only; so central's Commit goes
// after that question, for a host at the VTEP its binding names.
type endpoint struct{ grpc.ClientConnInterface }

func (e *endpoint) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if req, ok := args.(*networkruntimev1alpha1.CommitRequest); ok && req.GetDelegation() == nil && req.GetHost() != nil {
		if at, err := evpncontext.DecodeBinding(req.GetBinding()); err == nil {
			_, err := networkruntimev1alpha1.NewNetworkRuntimeClient(e.ClientConnInterface).AssessHosts(ctx, &networkruntimev1alpha1.AssessHostsRequest{
				Hosts: []*corev1alpha1.HostTarget{{Host: req.GetHost(), Addresses: []string{at.VTEP.String()}}}})
			if err != nil {
				return err
			}
		}
	}
	return e.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// contextOf is a grant context of s's own.
func contextOf(s *corev1alpha1.NetworkSubject) evpncontext.Context {
	h := sha256.Sum256([]byte(s.GetMachineId() + "/" + s.GetInterface()))
	return evpncontext.Context{
		VNI: 10001, MAC: fmt.Sprintf("02:ec:%02x:%02x:%02x:%02x", h[0], h[1], h[2], h[3]),
		IP: fmt.Sprintf("10.%d.%d.%d", h[4], h[5], max(h[6], 2)), PrefixLen: 8, MTU: 1450,
	}
}

// TestRoutesReachTheFabricAndSurviveARestart: a committed attachment's
// routes reach another speaker through the reflector; a new backend on the
// same FabricSubjects originates them again.
func TestRoutesReachTheFabricAndSurviveARestart(t *testing.T) {
	b, store, host := realBackend(t)
	ctx := context.Background()
	must(t, commit(b, "a1", 1, active, nodeA))
	want := routes.Fabric([]routes.Route{route(nodeA, 1, routes.PrefActive)})
	waitRoutes(t, host, want)

	rec := &recorder{}
	if _, err := New(ctx, Config{Store: store, Originator: rec}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rec.routes(), want) {
		t.Fatalf("restored routes %+v, want %+v", rec.routes(), want)
	}
	_, err := b.Withdraw(ctx, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "a1", Subject: subj, Epoch: 1})
	must(t, err)
	waitRoutes(t, host, nil)
}

func waitRoutes(t *testing.T, sp *speaker.Speaker, want []routes.Route) {
	t.Helper()
	var got []routes.Route
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		var err error
		if got, err = sp.Routes(context.Background()); err == nil && reflect.DeepEqual(got, want) {
			return
		}
	}
	t.Fatalf("the fabric's routes:\n %+v\nwant:\n %+v", got, want)
}
