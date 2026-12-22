// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// subjectCache starts an informer cache of ns's FabricSubjects until the
// test ends.
func subjectCache(t *testing.T, cfg *rest.Config, ns string) cache.Cache {
	t.Helper()
	c, err := cache.New(cfg, cache.Options{Scheme: kubetest.Scheme(), DefaultNamespaces: map[string]cache.Config{ns: {}}})
	must(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	_, err = c.GetInformer(ctx, &evpnv1alpha1.FabricSubject{})
	must(t, err)
	done := make(chan struct{})
	go func() { defer close(done); _ = c.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	if !c.WaitForCacheSync(ctx) {
		t.Fatal("the cache never synced")
	}
	return c
}

// liveReads counts the reads a client makes of the apiserver.
func liveReads(c client.WithWatch, n *atomic.Int32) client.Client {
	return interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			n.Add(1)
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			n.Add(1)
			return c.List(ctx, list, opts...)
		},
	})
}

// TestResyncReadsTheCache (final review I2): the backend's resync reads the
// FabricSubjects from an informer cache, and reads none from the apiserver
// while the cache shows each as the backend wrote it. A subject another
// writer created (a deposed leader's create) is still adopted: read live,
// stamped with the leader's token, and originated.
func TestResyncReadsTheCache(t *testing.T) {
	_, cfg := kubetest.Start(t)
	direct, err := client.NewWithWatch(cfg, client.Options{Scheme: kubetest.Scheme()})
	must(t, err)
	ns := kubetest.Namespace(t, direct)
	// A leader with token 1, deposed once the next one claimed the subjects.
	ow, err := New(context.Background(), Config{Store: &CRDStore{Client: direct, Namespace: ns, LeaderToken: 1}, Originator: &recorder{}})
	must(t, err)
	var reads atomic.Int32
	store := &CRDStore{Client: liveReads(direct, &reads), Cache: subjectCache(t, cfg, ns), Namespace: ns, LeaderToken: 2}
	rec := &recorder{}
	b, err := New(context.Background(), Config{Store: store, Originator: rec})
	must(t, err)
	const n = 20
	for i := range n {
		must(t, scaleCommit(b, i))
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var list evpnv1alpha1.FabricSubjectList
		must(t, store.Cache.List(context.Background(), &list, client.InNamespace(ns)))
		if len(list.Items) == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cache has %d subjects, want %d", len(list.Items), n)
		}
	}
	time.Sleep(200 * time.Millisecond) // the cache has the last versions
	reads.Store(0)
	b.resync(context.Background())
	if got := reads.Load(); got != 0 {
		t.Fatalf("a resync with nothing changed read the apiserver %d times, want none", got)
	}

	// The deposed leader creates a subject.
	foreign := &Subject{MachineID: "foreign", Interface: "eth0"}
	_, err = ow.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: "f1", Subject: &corev1alpha1.NetworkSubject{MachineId: foreign.MachineID, Interface: "eth0"},
		Epoch: 1, Mode: active, Context: gctxOf("02:ec:00:00:00:99"), Binding: bindingOf(nodeB, "02:ec:00:00:00:99"),
	})
	must(t, err)
	want := route(nodeB, 1, routes.PrefActive)
	want.MAC = "02:ec:00:00:00:99"
	for deadline := time.Now().Add(10 * time.Second); !slices.Contains(rec.routes(), want); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the foreign subject was never adopted: %+v", rec.routes())
		}
		b.resync(context.Background())
	}
	obj := &evpnv1alpha1.FabricSubject{}
	must(t, direct.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: ObjectName(foreign.Key())}, obj))
	if obj.Spec.LeaderToken != 2 {
		t.Fatalf("the adopted subject has token %d, want 2", obj.Spec.LeaderToken)
	}
}

// TestAnUndecodableSubjectStopsNothing (final review m5): a FabricSubject
// whose state cannot be decoded is skipped and logged, by New and by the
// resync: every other subject is served, and the verbs of that one are
// Unavailable while it cannot be read.
func TestAnUndecodableSubjectStopsNothing(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	bad := &evpnv1alpha1.FabricSubject{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ObjectName("m1/eth0")},
		Spec:       evpnv1alpha1.FabricSubjectSpec{MachineID: "m1", Interface: "eth0", Tracker: &runtime.RawExtension{Raw: []byte(`{"active":"one"}`)}},
	}
	must(t, c.Create(context.Background(), bad))
	rec := &recorder{}
	b, err := New(context.Background(), Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 1}, Originator: rec})
	must(t, err)
	must(t, scaleCommit(b, 7))
	b.resync(context.Background())
	if len(rec.routes()) != 2 {
		t.Fatalf("routes %+v, want the good subject's and its IMET", rec.routes())
	}
	if err := commit(b, "a1", 1, active, nodeA); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit of the undecodable subject: %v, want Unavailable", err)
	}
}
