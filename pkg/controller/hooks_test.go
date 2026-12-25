// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/ipam"
)

// grant is a central NetworkAttachment as the instance controller makes
// it; the hooks only read it, so it is never stored here.
func grant(ns, network, machineUID, iface string, epoch int64) *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("m.e%d.%s", epoch, iface), UID: types.UID(fmt.Sprintf("%s-e%d-%s", machineUID, epoch, iface)),
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: machineUID, runtimev1alpha1.LabelProvider: "evpn.ectobase.dev"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn.ectobase.dev", UID: "evpn-uid"}, Interface: iface, Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive,
			BackendRef: &runtimev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: network}},
	}
}

func hooksFor(t *testing.T) (*Hooks, client.Client, string) {
	t.Helper()
	c := runNetworks(t, VNIRange{First: 300, Last: 399})
	ns := kubetest.Namespace(t, c)
	return &Hooks{Client: c, Reader: c, Fabric: "default"}, c, ns
}

func prepare(t *testing.T, h *Hooks, g *runtimev1alpha1.NetworkAttachment) evpncontext.Context {
	t.Helper()
	b, err := h.Prepare(context.Background(), g)
	if err != nil {
		t.Fatal(err)
	}
	c, err := evpncontext.Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestConstrain(t *testing.T) {
	h := &Hooks{Fabric: "f1"}
	sel, live, err := h.Constrain(context.Background(), grant("ns", "blue", "m", "eth0", 1))
	if err != nil || !live || len(sel) != 1 || sel[0].MatchLabels[evpnv1alpha1.LabelFabric] != "f1" {
		t.Fatalf("Constrain = %v, %v, %v; want the fabric's pools and live migration", sel, live, err)
	}
}

// TestPrepareLeasesPerSubject: every epoch of a subject gets one lease, so
// a migration target has its source's MAC and address; another subject
// gets the next address; Release drops a grant, and the lease with the
// last.
func TestPrepareLeasesPerSubject(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)

	e1, e2 := grant(ns, "blue", "m1", "eth0", 1), grant(ns, "blue", "m1", "eth0", 2)
	c1 := prepare(t, h, e1)
	if c1.Network != string(n.UID) || c1.VNI != uint32(n.Status.VNI) || c1.IP != "10.10.0.2" || c1.PrefixLen != 24 || c1.MTU != 1450 {
		t.Fatalf("context %+v: want network %s, VNI %d, 10.10.0.2/24, MTU 1450", c1, n.UID, n.Status.VNI)
	}
	if again := prepare(t, h, e1); again != c1 {
		t.Fatalf("a repeated Prepare: %+v, want %+v", again, c1)
	}
	if c2 := prepare(t, h, e2); c2 != c1 {
		t.Fatalf("the next epoch's context %+v, want the subject's %+v", c2, c1)
	}
	other := prepare(t, h, grant(ns, "blue", "m2", "eth0", 1))
	if other.IP != "10.10.0.3" || other.MAC == c1.MAC {
		t.Fatalf("another subject: %+v, want 10.10.0.3 and another MAC", other)
	}
	lease := &evpnv1alpha1.NetworkLease{}
	key := client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0", "blue")}
	if err := c.Get(context.Background(), key, lease); err != nil || len(lease.Spec.Grants) != 2 || lease.OwnerReferences[0].UID != n.UID {
		t.Fatalf("lease %+v, %v: want two grants, owned by the network", lease, err)
	}
	if err := h.Release(context.Background(), e1); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, lease); err != nil || len(lease.Spec.Grants) != 1 {
		t.Fatalf("after one Release: %+v, %v", lease.Spec, err)
	}
	if err := h.Release(context.Background(), e2); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, lease); !apierrors.IsNotFound(err) {
		t.Fatalf("after the last Release the lease is still there: %v", err)
	}
	if err := h.Release(context.Background(), e2); err != nil {
		t.Fatalf("a repeated Release: %v", err)
	}
}

func TestOverlappingNetworksLeaseIndependently(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	newNetwork(t, c, ns, "red", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	waitNetwork(t, c, ns, "red", "Ready", ready)
	b, r := prepare(t, h, grant(ns, "blue", "m1", "eth0", 1)), prepare(t, h, grant(ns, "red", "m2", "eth0", 1))
	if b.IP != r.IP || b.VNI == r.VNI {
		t.Fatalf("blue %+v, red %+v: want the same first address in two VNIs", b, r)
	}
}

func TestPrepareConcurrentSubjectsGetDistinctAddresses(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	var wg sync.WaitGroup
	ips := make([]string, 20)
	for i := range ips {
		wg.Go(func() {
			b, err := h.Prepare(context.Background(), grant(ns, "blue", fmt.Sprintf("m%d", i), "eth0", 1))
			if err != nil {
				t.Error(err)
				return
			}
			got, _ := evpncontext.Decode(b)
			ips[i] = got.IP
		})
	}
	wg.Wait()
	seen := map[string]bool{}
	for _, ip := range ips {
		if seen[ip] {
			t.Fatalf("address %s leased twice: %v", ip, ips)
		}
		seen[ip] = true
	}
}

func TestPrepareRefuses(t *testing.T) {
	h, c, ns := hooksFor(t)
	bad := grant(ns, "blue", "m1", "eth0", 1)
	bad.Spec.BackendRef.Kind = "Subnet"
	if _, err := h.Prepare(context.Background(), bad); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("a ref to another kind: %v, want ErrInvalid", err)
	}
	noLabel := grant(ns, "blue", "m1", "eth0", 1)
	delete(noLabel.Labels, runtimev1alpha1.LabelMachineUID)
	if _, err := h.Prepare(context.Background(), noLabel); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("no machine-uid label: %v, want ErrInvalid", err)
	}
	missing := grant(ns, "nowhere", "m1", "eth0", 1)
	if _, err := h.Prepare(context.Background(), missing); err == nil || errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("a Network that does not exist (yet): %v, want a transient error", err)
	}
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	newNetwork(t, c, ns, "red", "10.20.0.0/24")
	waitNetwork(t, c, ns, "red", "Ready", ready)
	prepare(t, h, grant(ns, "blue", "m1", "eth0", 1))
	// A lease per Network: the subject gets one of red too (a live
	// migration that moves the interface).
	if got := prepare(t, h, grant(ns, "red", "m1", "eth0", 2)); got.IP != "10.20.0.2" {
		t.Fatalf("the subject on red: %+v, want 10.20.0.2", got)
	}
}

// claimsOf returns the claims of a subject.
func claimsOf(t *testing.T, c client.Client, ns, machineID, iface string) []evpnv1alpha1.NetworkAddressClaim {
	t.Helper()
	var list evpnv1alpha1.NetworkAddressClaimList
	if err := c.List(context.Background(), &list, client.InNamespace(ns), client.MatchingLabels{evpnv1alpha1.LabelSubject: evpnv1alpha1.SubjectLabel(machineID, iface)}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

func newClaim(t *testing.T, c client.Client, n *evpnv1alpha1.Network, kind evpnv1alpha1.AddressKind, addr, machineID, iface string) {
	t.Helper()
	cl := &evpnv1alpha1.NetworkAddressClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: n.Namespace, Name: evpnv1alpha1.ClaimName(n.Name, kind, addr),
			Labels: map[string]string{evpnv1alpha1.LabelNetwork: n.Name, evpnv1alpha1.LabelSubject: evpnv1alpha1.SubjectLabel(machineID, iface)}},
		Spec: evpnv1alpha1.NetworkAddressClaimSpec{Network: n.Name, Kind: kind, Address: addr, MachineID: machineID, Interface: iface},
	}
	if err := c.Create(context.Background(), cl); err != nil {
		t.Fatal(err)
	}
}

// TestPrepareClaimsItsAddresses: a lease's IP and MAC are claimed by its
// subject, owned by the Network; Release deletes the claims with the lease.
func TestPrepareClaimsItsAddresses(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	g := grant(ns, "blue", "m1", "eth0", 1)
	got := prepare(t, h, g)
	claims := claimsOf(t, c, ns, "m1", "eth0")
	want := map[string]bool{evpnv1alpha1.ClaimName("blue", evpnv1alpha1.AddressIP, got.IP): true, evpnv1alpha1.ClaimName("blue", evpnv1alpha1.AddressMAC, got.MAC): true}
	if len(claims) != 2 {
		t.Fatalf("claims %+v, want the IP's and the MAC's", claims)
	}
	for _, cl := range claims {
		if !want[cl.Name] || !cl.Holds("m1", "eth0") || cl.Labels[evpnv1alpha1.LabelNetwork] != "blue" || len(cl.OwnerReferences) != 1 || cl.OwnerReferences[0].UID != n.UID {
			t.Fatalf("claim %+v: want one of %v, held by m1/eth0, owned by and labelled with the network", cl, want)
		}
	}
	if err := h.Release(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	if claims := claimsOf(t, c, ns, "m1", "eth0"); len(claims) != 0 {
		t.Fatalf("after the last Release: claims %+v", claims)
	}
}

// TestPrepareSkipsAddressesClaimedByOthers: an IP or MAC another subject
// claimed (another replica, say) is skipped for the next candidate.
func TestPrepareSkipsAddressesClaimedByOthers(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	newClaim(t, c, n, evpnv1alpha1.AddressIP, "10.10.0.2", "other", "eth0")
	newClaim(t, c, n, evpnv1alpha1.AddressMAC, ipam.MAC("m1/eth0", 0), "other", "eth0")
	got := prepare(t, h, grant(ns, "blue", "m1", "eth0", 1))
	if got.IP != "10.10.0.3" || got.MAC != ipam.MAC("m1/eth0", 1) {
		t.Fatalf("context %+v: want 10.10.0.3 and the second candidate MAC %s", got, ipam.MAC("m1/eth0", 1))
	}
}

// TestPrepareReusesItsOwnClaims: claims a subject already holds (a Prepare
// that failed before its lease) are its addresses: Prepare stays
// idempotent.
func TestPrepareReusesItsOwnClaims(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	newClaim(t, c, n, evpnv1alpha1.AddressIP, "10.10.0.7", "m1", "eth0")
	newClaim(t, c, n, evpnv1alpha1.AddressMAC, "02:ec:00:00:00:07", "m1", "eth0")
	got := prepare(t, h, grant(ns, "blue", "m1", "eth0", 1))
	if got.IP != "10.10.0.7" || got.MAC != "02:ec:00:00:00:07" {
		t.Fatalf("context %+v: want the subject's claimed 10.10.0.7 and 02:ec:00:00:00:07", got)
	}
	if claims := claimsOf(t, c, ns, "m1", "eth0"); len(claims) != 2 {
		t.Fatalf("claims %+v, want the two it had", claims)
	}
}

// TestReleaseWithoutALeaseDropsItsClaims: a subject's claims without a
// lease (a Prepare that never finished) go with its grant's Release.
func TestReleaseWithoutALeaseDropsItsClaims(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	newClaim(t, c, n, evpnv1alpha1.AddressIP, "10.10.0.7", "m1", "eth0")
	if err := h.Release(context.Background(), grant(ns, "blue", "m1", "eth0", 1)); err != nil {
		t.Fatal(err)
	}
	if claims := claimsOf(t, c, ns, "m1", "eth0"); len(claims) != 0 {
		t.Fatalf("claims %+v, want none", claims)
	}
}

// TestPrepareAcrossReplicasGetsDistinctAddresses: two Hooks, as two
// controller replicas during a leader handover (no shared mutex), prepare
// concurrently on one Network: the apiserver's claims keep every IP and MAC
// distinct.
func TestPrepareAcrossReplicasGetsDistinctAddresses(t *testing.T) {
	_, c, ns := hooksFor(t)
	replicas := []*Hooks{{Client: c, Reader: c, Fabric: "default"}, {Client: c, Reader: c, Fabric: "default"}}
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	const n = 30
	got := make([]evpncontext.Context, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			b, err := replicas[i%2].Prepare(context.Background(), grant(ns, "blue", fmt.Sprintf("m%d", i), "eth0", 1))
			if err != nil {
				t.Error(err)
				return
			}
			got[i], _ = evpncontext.Decode(b)
		})
	}
	wg.Wait()
	ips, macs := map[string]bool{}, map[string]bool{}
	for _, g := range got {
		if ips[g.IP] || macs[g.MAC] {
			t.Fatalf("an address leased twice: %+v", got)
		}
		ips[g.IP], macs[g.MAC] = true, true
	}
	var leases evpnv1alpha1.NetworkLeaseList
	if err := c.List(context.Background(), &leases, client.InNamespace(ns)); err != nil || len(leases.Items) != n {
		t.Fatalf("%d leases, %v; want %d", len(leases.Items), err, n)
	}
}

// TestPrepareAcrossReplicasOneSubject: two replicas preparing one subject's
// two grants at once end with one lease, holding both grants.
func TestPrepareAcrossReplicasOneSubject(t *testing.T) {
	_, c, ns := hooksFor(t)
	replicas := []*Hooks{{Client: c, Reader: c, Fabric: "default"}, {Client: c, Reader: c, Fabric: "default"}}
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	got := make([]evpncontext.Context, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			b, err := replicas[i].Prepare(context.Background(), grant(ns, "blue", "m1", "eth0", int64(i+1)))
			if err != nil {
				t.Error(err)
				return
			}
			got[i], _ = evpncontext.Decode(b)
		})
	}
	wg.Wait()
	if got[0] != got[1] {
		t.Fatalf("two epochs of one subject: %+v and %+v", got[0], got[1])
	}
	lease := &evpnv1alpha1.NetworkLease{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0", "blue")}, lease); err != nil || len(lease.Spec.Grants) != 2 {
		t.Fatalf("lease %+v, %v: want both grants", lease.Spec, err)
	}
	if claims := claimsOf(t, c, ns, "m1", "eth0"); len(claims) != 2 {
		t.Fatalf("claims %+v, want the lease's two", claims)
	}
}
