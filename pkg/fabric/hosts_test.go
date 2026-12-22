// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

var hostA, hostB = &corev1alpha1.HostIncarnation{Name: "a", Uid: "uid-a"}, &corev1alpha1.HostIncarnation{Name: "b", Uid: "uid-b"}

func targetOf(h *corev1alpha1.HostIncarnation, addrs ...string) *corev1alpha1.HostTarget {
	return &corev1alpha1.HostTarget{Host: h, Addresses: addrs}
}

// assess assesses hosts and returns the answers, one per host in order.
func assess(t *testing.T, b *Backend, hosts ...*corev1alpha1.HostTarget) []*corev1alpha1.HostReadiness {
	t.Helper()
	resp, err := b.AssessHosts(context.Background(), &networkruntimev1alpha1.AssessHostsRequest{Hosts: hosts})
	must(t, err)
	if len(resp.GetHosts()) != len(hosts) {
		t.Fatalf("%d assessments of %d hosts", len(resp.GetHosts()), len(hosts))
	}
	for i, r := range resp.GetHosts() {
		if r.GetHost().GetUid() != hosts[i].GetHost().GetUid() || !r.GetExclusionGuarantee() {
			t.Fatalf("assessment %d: %v, want host %s, and the exclusion guarantee whatever its readiness", i, r, hosts[i].GetHost().GetUid())
		}
	}
	return resp.GetHosts()
}

func expectReason(t *testing.T, r *corev1alpha1.HostReadiness, reason string) {
	t.Helper()
	if r.GetReady() != (reason == "") || r.GetReadyReason() != reason || !r.GetReady() && r.GetMessage() == "" {
		t.Fatalf("host %s: %v, want reason %q", r.GetHost().GetName(), r, reason)
	}
}

// TestAssessHostsShowsAddressFences: a host an address fence cuts off is
// not ready, whichever of its addresses the fence names and with a backend
// that restarted too, until the fenced Machine recovered elsewhere; no
// other host is touched.
func TestAssessHostsShowsAddressFences(t *testing.T) {
	b, st, rec := newBackend(t)
	a, other := targetOf(hostA, "10.0.0.1", "::ffff:"+nodeA), targetOf(hostB, nodeB)
	for _, r := range assess(t, b, a, other) {
		expectReason(t, r, "")
		if !r.GetFenceIntegrityHealthy() || len(r.GetIncidents()) != 0 {
			t.Fatalf("%v, want healthy", r)
		}
	}
	must(t, commit(b, "a1", 1, active, nodeA))
	must(t, lost(b, subj, 1, "10.0.0.1", nodeA))
	check := func(b *Backend) {
		t.Helper()
		got := assess(t, b, a, other)
		expectReason(t, got[0], runtimev1alpha1.ReasonOutstandingHostFence)
		expectReason(t, got[1], "")
		if !got[0].GetFenceIntegrityHealthy() {
			t.Fatalf("%v: a fence that stands is no incident", got[0])
		}
	}
	check(b)
	b, err := New(context.Background(), Config{Store: st, Originator: rec})
	must(t, err)
	check(b)
	// The reflectors being gone does not hide it.
	rec.down = true
	expectReason(t, assess(t, b, a)[0], runtimev1alpha1.ReasonOutstandingHostFence)
	rec.down = false

	must(t, commit(b, "a2", 2, active, nodeB))
	check(b)
	_, err = b.Unfence(context.Background(), &networkruntimev1alpha1.UnfenceRequest{Subject: subj})
	must(t, err)
	expectReason(t, assess(t, b, a)[0], "")
}

// TestAssessHostsWithoutAReflector: with no reflector connected no host is
// ready; the backend stays ready to be asked, and disturbs no route.
func TestAssessHostsWithoutAReflector(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	rec.down = true
	for _, r := range assess(t, b, targetOf(hostA, nodeA), targetOf(hostB, nodeB)) {
		expectReason(t, r, runtimev1alpha1.ReasonProviderUnavailable)
	}
	expectRoutes(t, rec, route(nodeA, 1, routes.PrefActive))
	must(t, commit(b, "a1", 1, active, nodeA))
	rec.down = false
	expectReason(t, assess(t, b, targetOf(hostA, nodeA))[0], "")
}

// TestAssessHostsNeedsAnIPv4Address: a host with none has no VTEP evpn
// could know of, or fence.
func TestAssessHostsNeedsAnIPv4Address(t *testing.T) {
	b, _, _ := newBackend(t)
	for _, addrs := range [][]string{nil, {"2001:db8::1"}, {"192.0.2.0/24"}} {
		expectReason(t, assess(t, b, targetOf(hostA, addrs...))[0], ReasonNoHostAddress)
	}
}

// TestAssessHostsOnlyWhileLeading: a deposed backend knows nothing of the
// fences any more, and says so.
func TestAssessHostsOnlyWhileLeading(t *testing.T) {
	var err error
	b, err2 := New(context.Background(), Config{Store: NewMemoryStore(), Originator: &recorder{}, Leading: func() error { return err }})
	must(t, err2)
	err = errors.New("the Lease is lost")
	if _, err := b.AssessHosts(context.Background(), &networkruntimev1alpha1.AssessHostsRequest{Hosts: []*corev1alpha1.HostTarget{targetOf(hostA, nodeA)}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("AssessHosts of a deposed backend: %v, want Unavailable", err)
	}
}

// TestAssessHostsReportsUnreadableFences: a stored subject that cannot be
// decoded may hold an address fence nobody enforces: the integrity of
// every host's exclusion is in doubt, by an incident that names the object,
// until it can be read or is gone. Readiness is another matter.
func TestAssessHostsReportsUnreadableFences(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	bad := &evpnv1alpha1.FabricSubject{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: ObjectName("m1/eth0")},
		Spec:       evpnv1alpha1.FabricSubjectSpec{MachineID: "m1", Interface: "eth0", Tracker: &runtime.RawExtension{Raw: []byte(`{"active":"one"}`)}},
	}
	must(t, c.Create(context.Background(), bad))
	b, err := New(context.Background(), Config{Store: &CRDStore{Client: c, Namespace: ns, LeaderToken: 1}, Originator: &recorder{}})
	must(t, err)
	for range 2 {
		r := assess(t, b, targetOf(hostA, nodeA))[0]
		if !r.GetReady() || r.GetFenceIntegrityHealthy() || len(r.GetIncidents()) != 1 || !strings.Contains(r.GetIncidents()[0].GetId(), bad.Name) ||
			r.GetIncidents()[0].GetScope() != string(runtimev1alpha1.IncidentScopeProvider) || !strings.Contains(r.GetMessage(), bad.Name) {
			t.Fatalf("%v, want ready, and an incident of scope Provider that names %s", r, bad.Name)
		}
		b.resync(context.Background())
	}
	must(t, c.Delete(context.Background(), bad))
	b.resync(context.Background())
	if r := assess(t, b, targetOf(hostA, nodeA))[0]; !r.GetFenceIntegrityHealthy() || len(r.GetIncidents()) != 0 || r.GetMessage() != "" {
		t.Fatalf("%v, want healthy again", r)
	}
}

// TestCommitOnlyOnTheHostsOwnVTEP: a Commit that names its host is refused
// when the binding's VTEP is none of that host's addresses, and waits
// while the host is unknown; neither originates a route. An attachment
// committed before is not checked again: a restarted backend, which has
// assessed no host yet, takes it as it is.
func TestCommitOnlyOnTheHostsOwnVTEP(t *testing.T) {
	b, st, rec := newBackend(t)
	on := func(b *Backend, h *corev1alpha1.HostIncarnation, node string) error {
		_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "a1", Subject: subj, Epoch: 1, Mode: active, Context: gctx, Binding: bindingOf(node, mac), Host: h})
		return err
	}
	if err := on(b, hostA, nodeA); status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit on a host not assessed: %v, want Unavailable", err)
	}
	assess(t, b, targetOf(hostA, "10.0.0.1", nodeA), targetOf(hostB, nodeB))
	if err := on(b, hostA, nodeB); eristatus.Reason(err) != eristatus.ReasonConflict || !strings.Contains(err.Error(), nodeB) || !strings.Contains(err.Error(), "10.0.0.1, "+nodeA) {
		t.Fatalf("Commit on another host's VTEP: %v, want CONFLICT naming it and the host's addresses", err)
	}
	expectRoutes(t, rec)
	if st.puts != 0 {
		t.Fatalf("%d writes for refused Commits", st.puts)
	}
	must(t, on(b, hostA, nodeA))
	want := route(nodeA, 1, routes.PrefActive)
	expectRoutes(t, rec, want)

	b, err := New(context.Background(), Config{Store: st, Originator: rec})
	must(t, err)
	must(t, on(b, hostA, nodeA))
	assess(t, b, targetOf(hostB, nodeB))
	must(t, on(b, hostA, nodeA))
	if !slices.Contains(rec.routes(), want) {
		t.Fatalf("routes %+v", rec.routes())
	}
}

// TestAFenceNeedsAReflector: a Fence with no reflector connected is
// recorded, but Unavailable, which core retries: the hosts still have the
// routes it withdrew. With a reflector back, it is OK.
func TestAFenceNeedsAReflector(t *testing.T) {
	b, _, rec := newBackend(t)
	must(t, commit(b, "a1", 1, active, nodeA))
	rec.down = true
	if err := lost(b, subj, 1, nodeA); status.Code(err) != codes.Unavailable {
		t.Fatalf("Fence without a reflector: %v, want Unavailable", err)
	}
	expectRoutes(t, rec)
	expectReason(t, assess(t, b, targetOf(hostA, nodeA))[0], runtimev1alpha1.ReasonOutstandingHostFence)
	rec.down = false
	must(t, lost(b, subj, 1, nodeA))
}
