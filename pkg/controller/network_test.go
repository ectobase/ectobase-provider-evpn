// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
)

// runNetworks runs a network controller with the given range until the
// test ends.
func runNetworks(t *testing.T, vnis VNIRange) client.Client {
	t.Helper()
	c, cfg := kubetest.Start(t)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: kubetest.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := (&NetworkReconciler{Client: mgr.GetClient(), Reader: c, VNIs: vnis, FabricMTU: 1500, ExhaustedRetry: time.Second}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = mgr.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return c
}

func newNetwork(t *testing.T, c client.Client, ns, name, cidr string) *evpnv1alpha1.Network {
	t.Helper()
	n := &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: evpnv1alpha1.NetworkSpec{CIDR: cidr}}
	if err := c.Create(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	return n
}

// waitNetwork waits until the Network satisfies cond.
func waitNetwork(t *testing.T, c client.Client, ns, name string, what string, cond func(*evpnv1alpha1.Network) bool) *evpnv1alpha1.Network {
	t.Helper()
	n := &evpnv1alpha1.Network{}
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, n); err == nil && cond(n) {
			return n
		}
	}
	t.Fatalf("network %s/%s: waited for %s; last %+v", ns, name, what, n.Status)
	return nil
}

func ready(n *evpnv1alpha1.Network) bool {
	return meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady)
}

func TestNetworksGetDistinctVNIsAndTheDefaultMTU(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 100, Last: 101})
	ns := kubetest.Namespace(t, c)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	blue := waitNetwork(t, c, ns, "blue", "Ready", ready)
	newNetwork(t, c, ns, "red", "10.10.0.0/24") // overlapping CIDRs are fine
	red := waitNetwork(t, c, ns, "red", "Ready", ready)
	if blue.Status.VNI == red.Status.VNI || blue.Status.VNI < 100 || red.Status.VNI > 101 {
		t.Fatalf("VNIs %d and %d: want two distinct ones of 100-101", blue.Status.VNI, red.Status.VNI)
	}
	if blue.Status.MTU != 1450 {
		t.Fatalf("MTU %d, want the fabric's 1500 minus 50", blue.Status.MTU)
	}
	newNetwork(t, c, ns, "green", "10.20.0.0/24")
	waitNetwork(t, c, ns, "green", "VNIRangeExhausted", func(n *evpnv1alpha1.Network) bool {
		cond := meta.FindStatusCondition(n.Status.Conditions, evpnv1alpha1.ConditionReady)
		return cond != nil && cond.Reason == evpnv1alpha1.ReasonVNIRangeExhausted && n.Status.VNI == 0
	})
	// Deleting blue frees its VNI for green.
	if err := c.Delete(context.Background(), blue); err != nil {
		t.Fatal(err)
	}
	waitNetwork(t, c, ns, "green", "the freed VNI", func(n *evpnv1alpha1.Network) bool { return n.Status.VNI == blue.Status.VNI })
}

func TestANetworkStaysWhileALeaseOfItExists(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 200, Last: 299})
	ns := kubetest.Namespace(t, c)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	lease := &evpnv1alpha1.NetworkLease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "m.eth0", Labels: map[string]string{evpnv1alpha1.LabelNetwork: "blue"}},
		Spec:       evpnv1alpha1.NetworkLeaseSpec{Network: "blue", MachineID: "m", Interface: "eth0", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", Grants: []string{"g"}},
	}
	if err := c.Create(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	waitNetwork(t, c, ns, "blue", "held by its finalizer", func(n *evpnv1alpha1.Network) bool { return !n.DeletionTimestamp.IsZero() })
	if err := c.Delete(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := c.Get(context.Background(), client.ObjectKeyFromObject(n), &evpnv1alpha1.Network{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the network stays after its last lease went: %v", err)
		}
	}
}

// TestADeletedNetworkDropsItsClaims: claims left without a lease (a
// Prepare that never finished) go with their Network, so a Network
// created again under its name starts free.
func TestADeletedNetworkDropsItsClaims(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 400, Last: 499})
	ns := kubetest.Namespace(t, c)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	newClaim(t, c, n, evpnv1alpha1.AddressIP, "10.10.0.2", "m", "eth0")
	if err := c.Delete(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := c.Get(context.Background(), client.ObjectKeyFromObject(n), &evpnv1alpha1.Network{})
		if apierrors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the network stays: %v", err)
		}
	}
	if claims := claimsOf(t, c, ns, "m", "eth0"); len(claims) != 0 {
		t.Fatalf("claims %+v outlived their network", claims)
	}
}

// vniClaim returns the claim of vni, or nil.
func vniClaim(t *testing.T, c client.Client, vni int32) *evpnv1alpha1.NetworkVNIClaim {
	t.Helper()
	claim := &evpnv1alpha1.NetworkVNIClaim{}
	err := c.Get(context.Background(), client.ObjectKey{Name: evpnv1alpha1.VNIClaimName(vni)}, claim)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return claim
}

// TestAVNIIsClaimedAndFreedWithItsNetwork: a Network's VNI is claimed in
// its name; the claim goes with the Network.
func TestAVNIIsClaimedAndFreedWithItsNetwork(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 500, Last: 599})
	ns := kubetest.Namespace(t, c)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	claim := vniClaim(t, c, n.Status.VNI)
	if claim == nil || !claim.Holds(n) || claim.Spec.Network.Namespace != ns || claim.Spec.Network.Name != "blue" {
		t.Fatalf("the claim of VNI %d: %+v", n.Status.VNI, claim)
	}
	if err := c.Delete(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); vniClaim(t, c, n.Status.VNI) != nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the VNI claim outlived its Network")
		}
	}
}

// TestAClaimedVNIIsSkipped: a VNI another Network claims is not given,
// whatever the Networks' status shows: the claims are the apiserver's
// record, which two controller replicas share.
func TestAClaimedVNIIsSkipped(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 600, Last: 601})
	ns := kubetest.Namespace(t, c)
	taken := &evpnv1alpha1.NetworkVNIClaim{ObjectMeta: metav1.ObjectMeta{Name: evpnv1alpha1.VNIClaimName(600)},
		Spec: evpnv1alpha1.NetworkVNIClaimSpec{VNI: 600, Network: evpnv1alpha1.NetworkReference{Namespace: "elsewhere", Name: "red", UID: "red-uid"}}}
	if err := c.Create(context.Background(), taken); err != nil {
		t.Fatal(err)
	}
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	if n := waitNetwork(t, c, ns, "blue", "Ready", ready); n.Status.VNI != 601 {
		t.Fatalf("VNI %d, want 601: 600 is claimed", n.Status.VNI)
	}
}

// TestAFreedVNIIsNotTheNextOne: the VNI that a deleted Network frees is not the
// one the next Network gets, neither from the same controller nor after a
// restart, which starts with nothing but the claims; and a Network that lost its
// answer finds its claim again. The UIDs are fixed, as they decide.
func TestAFreedVNIIsNotTheNextOne(t *testing.T) {
	c, _ := kubetest.Start(t)
	ctx := context.Background()
	start := func() *NetworkReconciler {
		return &NetworkReconciler{Client: c, Reader: c, VNIs: VNIRange{First: 10000, Last: 65535}}
	}
	network := func(i int) *evpnv1alpha1.Network {
		uid := fmt.Sprintf("5a0c1f5e-3d0b-4c55-9d3a-%012x", i)
		return &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: "tenants", Name: fmt.Sprintf("n%d", i), UID: types.UID(uid)}}
	}
	r := start()
	freed := map[int32]int{}
	for i := range 100 {
		if i%10 == 9 {
			r = start()
		}
		n := network(i)
		vni, err := r.allocate(ctx, n)
		if err != nil || vni < r.VNIs.First || vni > r.VNIs.Last {
			t.Fatalf("network %d: VNI %d, %v", i, vni, err)
		}
		if before, ok := freed[vni]; ok {
			t.Fatalf("network %d got VNI %d, which network %d freed", i, vni, before)
		}
		if again, err := start().allocate(ctx, n); err != nil || again != vni {
			t.Fatalf("network %d: VNI %d after a restart (%v), want its %d", i, again, err, vni)
		}
		if err := c.Delete(ctx, vniClaim(t, c, vni)); err != nil {
			t.Fatal(err)
		}
		freed[vni] = i
	}
}

// TestTheSearchForAVNIGoesRoundTheRange: from any start every free VNI of the
// range is found, and none outside of it.
func TestTheSearchForAVNIGoesRoundTheRange(t *testing.T) {
	c, _ := kubetest.Start(t)
	r := &NetworkReconciler{Client: c, Reader: c, VNIs: VNIRange{First: 1100, Last: 1106}}
	got, starts := map[int32]bool{}, map[int32]bool{}
	for i := range 7 {
		n := &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: "tenants", Name: fmt.Sprintf("r%d", i), UID: types.UID(fmt.Sprintf("round-%d", i))}}
		starts[r.startVNI(n)] = true
		// Kept: a claim of a Network that is gone would be reaped.
		vni, err := r.allocate(context.Background(), n)
		if err != nil || vni < 1100 || vni > 1106 || got[vni] {
			t.Fatalf("network %d: VNI %d (%v), after %v", i, vni, err, got)
		}
		got[vni] = true
	}
	if len(starts) == 1 || len(starts) == 7 {
		t.Fatalf("the starts are %v: want some that are taken", starts)
	}
}

// TestNetworksAcrossReplicasGetDistinctVNIs: two Network controllers (a
// leader handover) allocate at once; every Network gets its own VNI.
func TestNetworksAcrossReplicasGetDistinctVNIs(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 700, Last: 719})
	runNetworks(t, VNIRange{First: 700, Last: 719})
	ns := kubetest.Namespace(t, c)
	const count = 20
	for i := range count {
		newNetwork(t, c, ns, fmt.Sprintf("n%d", i), "10.10.0.0/24")
	}
	seen := map[int32]string{}
	for i := range count {
		name := fmt.Sprintf("n%d", i)
		n := waitNetwork(t, c, ns, name, "Ready", ready)
		if other, ok := seen[n.Status.VNI]; ok {
			t.Fatalf("%s and %s have VNI %d", other, name, n.Status.VNI)
		}
		seen[n.Status.VNI] = name
	}
}

// TestNetworkMTUIsCappedByTheFabric: a Network's MTU is at most the fabric
// MTU minus the VXLAN overhead, whatever spec.mtu asks, and a capped one
// says so (re-review m5): the condition MTUCapped, reason FabricMTU. One
// within the cap has no such condition.
func TestNetworkMTUIsCappedByTheFabric(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 800, Last: 899})
	ns := kubetest.Namespace(t, c)
	for name, mtu := range map[string]int32{"jumbo": 9000, "small": 1400} {
		n := &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24", MTU: mtu}}
		if err := c.Create(context.Background(), n); err != nil {
			t.Fatal(err)
		}
	}
	got := waitNetwork(t, c, ns, "jumbo", "Ready", ready)
	if got.Status.MTU != 1450 {
		t.Fatalf("MTU %d, want the fabric's 1500 minus 50", got.Status.MTU)
	}
	capped := meta.FindStatusCondition(got.Status.Conditions, evpnv1alpha1.ConditionMTUCapped)
	if capped == nil || capped.Status != metav1.ConditionTrue || capped.Reason != evpnv1alpha1.ReasonFabricMTU {
		t.Fatalf("conditions %+v: want MTUCapped True, FabricMTU", got.Status.Conditions)
	}
	small := waitNetwork(t, c, ns, "small", "Ready", ready)
	if small.Status.MTU != 1400 || meta.FindStatusCondition(small.Status.Conditions, evpnv1alpha1.ConditionMTUCapped) != nil {
		t.Fatalf("small: MTU %d, conditions %+v: want 1400, not capped", small.Status.MTU, small.Status.Conditions)
	}
}

// TestLeakedVNIClaimsAreReclaimed (re-review m3): a NetworkVNIClaim whose
// Network is gone (its finalizer never ran) or is another incarnation of
// that name (another UID) is deleted when the range has no free VNI left,
// and its VNI given out again.
func TestLeakedVNIClaimsAreReclaimed(t *testing.T) {
	c := runNetworks(t, VNIRange{First: 900, Last: 901})
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	for vni, name := range map[int32]string{900: "gone", 901: "blue"} {
		claim := &evpnv1alpha1.NetworkVNIClaim{
			ObjectMeta: metav1.ObjectMeta{Name: evpnv1alpha1.VNIClaimName(vni), Labels: map[string]string{evpnv1alpha1.LabelNetwork: name}},
			Spec:       evpnv1alpha1.NetworkVNIClaimSpec{VNI: vni, Network: evpnv1alpha1.NetworkReference{Namespace: ns, Name: name, UID: "a-previous-incarnation"}},
		}
		if err := c.Create(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	blue := waitNetwork(t, c, ns, "blue", "Ready", ready)
	newNetwork(t, c, ns, "red", "10.10.0.0/24")
	red := waitNetwork(t, c, ns, "red", "Ready", ready)
	if blue.Status.VNI == red.Status.VNI {
		t.Fatalf("blue and red have VNI %d", blue.Status.VNI)
	}
	for _, n := range []*evpnv1alpha1.Network{blue, red} {
		claim := &evpnv1alpha1.NetworkVNIClaim{}
		if err := c.Get(ctx, client.ObjectKey{Name: evpnv1alpha1.VNIClaimName(n.Status.VNI)}, claim); err != nil || !claim.Holds(n) {
			t.Fatalf("the claim of %s's VNI %d: %+v (%v)", n.Name, n.Status.VNI, claim.Spec, err)
		}
	}
}
