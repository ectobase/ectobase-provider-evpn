// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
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

// TestANewLeaderStampsEverySubjectBeforeItServes (re-review I1): the old
// leader (token 1) committed a subject the new leader (token 2) has not
// written since. Once the new leader's New returned, the old leader's
// Fence of that subject is refused, and the new leader never announces a
// route the store says is fenced.
func TestANewLeaderStampsEverySubjectBeforeItServes(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	oldRec, newRec := &recorder{}, &recorder{}
	old, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 1}, Originator: oldRec})
	must(t, err)
	must(t, commit(old, "a1", 1, active, nodeA))
	next, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 2}, Originator: newRec})
	must(t, err)
	expectRoutes(t, newRec, route(nodeA, 1, routes.PrefActive))

	_, fenceErr := old.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	stored, err := (&CRDStore{Client: c, Namespace: ns}).Get(ctx, "m1/eth0")
	must(t, err)
	if fenced := stored.Tracker.FencedUpTo >= 1; fenced && len(next.Routes()) > 0 {
		t.Errorf("the store has the subject fenced, the new leader announces %+v", next.Routes())
	}
	if status.Code(fenceErr) != codes.Unavailable {
		t.Fatalf("the deposed leader's Fence: %v, want Unavailable", fenceErr)
	}
	if stored.Tracker.FencedUpTo != 0 {
		t.Fatalf("stored %+v: the deposed leader wrote", stored.Tracker)
	}
	select {
	case <-old.Deposed():
	default:
		t.Fatal("the refused write did not depose the old backend")
	}
}

// TestRunAdoptsAnotherWritersSubjects (re-review I1): a subject the old
// leader created after the new leader's New (a create has no stored token
// to compare with) is read by the new leader's Run: its routes are
// originated, it is stamped, and the old leader's next write of it is
// refused.
func TestRunAdoptsAnotherWritersSubjects(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	oldRec, newRec := &recorder{}, &recorder{}
	old, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 1}, Originator: oldRec})
	must(t, err)
	next, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 2}, Originator: newRec, ResyncInterval: 50 * time.Millisecond})
	must(t, err)
	go next.Run(ctx)
	must(t, commit(old, "a1", 1, active, nodeA))
	for deadline := time.Now().Add(10 * time.Second); !slices.Equal(newRec.routes(), routes.Fabric([]routes.Route{route(nodeA, 1, routes.PrefActive)})); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the new leader never originated the old leader's subject: %+v", newRec.routes())
		}
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		obj := &evpnv1alpha1.FabricSubject{}
		must(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: ObjectName("m1/eth0")}, obj))
		if obj.Spec.LeaderToken == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the adopted subject has token %d, want 2", obj.Spec.LeaderToken)
		}
	}
	if _, err := old.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("the deposed leader's Fence of the adopted subject: %v, want Unavailable", err)
	}
}

// TestNextLeaderTokenSurvivesADeletedCounter (re-review I2): the leader
// token comes from the FabricEpoch counter, raised once per leadership.
// Deleted, it starts again above every stored token, so the next leader
// can still write and fence.
func TestNextLeaderTokenSurvivesADeletedCounter(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	for want := int64(1); want <= 2; want++ {
		if got, err := NextLeaderToken(ctx, c, ns, ""); err != nil || got != want {
			t.Fatalf("token %d (%v), want %d", got, err, want)
		}
	}
	old, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 5}, Originator: &recorder{}})
	must(t, err)
	must(t, commit(old, "a1", 1, active, nodeA))

	must(t, c.Delete(ctx, &evpnv1alpha1.FabricEpoch{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: evpnv1alpha1.FabricEpochName}}))
	token, err := NextLeaderToken(ctx, c, ns, "")
	if err != nil || token != 6 {
		t.Fatalf("token after the counter was deleted: %d (%v), want 6", token, err)
	}
	rec := &recorder{}
	next, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: token}, Originator: rec})
	must(t, err)
	_, err = next.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	must(t, err)
	expectRoutes(t, rec)
	if got, err := NextLeaderToken(ctx, c, ns, ""); err != nil || got != 7 {
		t.Fatalf("the token after that: %d (%v), want 7", got, err)
	}
}

// TestNextLeaderTokenSurvivesARestoredCounter: a FabricEpoch restored
// from an older backup still exists but is below the tokens the
// FabricSubjects carry. The next token is above both, so the next leader
// can still write and fence.
func TestNextLeaderTokenSurvivesARestoredCounter(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	for want := int64(1); want <= 2; want++ {
		if got, err := NextLeaderToken(ctx, c, ns, ""); err != nil || got != want {
			t.Fatalf("token %d (%v), want %d", got, err, want)
		}
	}
	old, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 5}, Originator: &recorder{}})
	must(t, err)
	must(t, commit(old, "a1", 1, active, nodeA))

	// A restore writes the old object again (the epoch never lowers in
	// place: the CRD refuses it).
	key := metav1.ObjectMeta{Namespace: ns, Name: evpnv1alpha1.FabricEpochName}
	must(t, c.Delete(ctx, &evpnv1alpha1.FabricEpoch{ObjectMeta: key}))
	must(t, c.Create(ctx, &evpnv1alpha1.FabricEpoch{ObjectMeta: key, Spec: evpnv1alpha1.FabricEpochSpec{Epoch: 1}}))
	token, err := NextLeaderToken(ctx, c, ns, "")
	if err != nil || token != 6 {
		t.Fatalf("token after the counter was restored to 1: %d (%v), want 6", token, err)
	}
	rec := &recorder{}
	next, err := New(ctx, Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: token}, Originator: rec})
	must(t, err)
	_, err = next.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, Reason: "HostLost"})
	must(t, err)
	expectRoutes(t, rec)
}
