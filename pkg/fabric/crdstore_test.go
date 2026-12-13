// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// TestCRDStoreAmbiguousWrite: the apiserver commits a FabricSubject write
// and the backend gets an error (a timeout after the commit). The Fence it
// carried withdraws the route at once, the retried Fence is OK, and a
// later Commit is not refused as a conflict with the backend's own write.
func TestCRDStoreAmbiguousWrite(t *testing.T) {
	_, cfg := kubetest.Start(t)
	direct, err := client.NewWithWatch(cfg, client.Options{Scheme: kubetest.Scheme()})
	must(t, err)
	var lose atomic.Bool
	timeout := errors.New("the request timed out after its commit")
	c := interceptor.NewClient(direct, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := c.Create(ctx, obj, opts...); err != nil || !lose.Load() {
				return err
			}
			return timeout
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := c.Update(ctx, obj, opts...); err != nil || !lose.Load() {
				return err
			}
			return timeout
		},
	})
	rec := &recorder{}
	b, err := New(context.Background(), Config{Store: &CRDStore{Client: c, Namespace: kubetest.Namespace(t, direct)}, Originator: rec})
	must(t, err)

	lose.Store(true)
	if err := commit(b, "a1", 1, active, nodeA); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit whose create was lost: %v, want Unavailable", err)
	}
	lose.Store(false)
	must(t, commit(b, "a1", 1, active, nodeA))
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))

	fence := &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"}
	lose.Store(true)
	if _, err := b.Fence(context.Background(), fence); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fence whose update was lost: %v, want Unavailable", err)
	}
	lose.Store(false)
	expectRoutes(t, rec)
	_, err = b.Fence(context.Background(), fence)
	must(t, err)
	must(t, commit(b, "a3", 3, active, nodeB))
	expectRoutes(t, rec, route(nodeB, 3, routes.PrefActive))
}

// TestADeposedLeaderCannotWrite: once the next leader (a higher leader
// token) wrote a subject, the previous one's writes of it are refused, and
// it learns the subject as stored.
func TestADeposedLeaderCannotWrite(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	oldRec, newRec := &recorder{}, &recorder{}
	old, err := New(context.Background(), Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 1}, Originator: oldRec})
	must(t, err)
	must(t, commit(old, "a1", 1, active, nodeA))
	next, err := New(context.Background(), Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 2}, Originator: newRec})
	must(t, err)
	_, err = next.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	must(t, err)
	expectRoutes(t, newRec)
	if err := commit(old, "a2", 2, target, nodeB); status.Code(err) != codes.Unavailable {
		t.Fatalf("the deposed leader's Commit: %v, want Unavailable", err)
	}
	expectRoutes(t, oldRec)
	if err := commit(old, "a2", 2, target, nodeB); status.Code(err) != codes.Unavailable {
		t.Fatalf("the deposed leader's retried Commit: %v, want Unavailable", err)
	}
	stored, err := (&CRDStore{Client: c, Namespace: ns}).Get(context.Background(), "m1/eth0")
	must(t, err)
	if _, ok := stored.Attachments["a2"]; ok || stored.Tracker.FencedUpTo != 1 {
		t.Fatalf("stored %+v: the deposed leader wrote", stored)
	}
}
