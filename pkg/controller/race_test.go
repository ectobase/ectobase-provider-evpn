// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ectobase/ectobase/pkg/computelet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// beforeLease returns a client that runs fn before it creates a
// NetworkLease: the moment a Prepare's checks are done and its lease not
// yet written.
func beforeLease(t *testing.T, fn func()) client.Client {
	t.Helper()
	_, cfg := kubetest.Start(t)
	direct, err := client.NewWithWatch(cfg, client.Options{Scheme: kubetest.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	return interceptor.NewClient(direct, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*evpnv1alpha1.NetworkLease); ok {
				fn()
			}
			return c.Create(ctx, obj, opts...)
		},
	})
}

// deleteNetwork deletes the Network and waits until it is gone: the
// finalizer found no lease.
func deleteNetwork(t *testing.T, c client.Client, n *evpnv1alpha1.Network) {
	t.Helper()
	if err := c.Delete(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := c.Get(context.Background(), client.ObjectKeyFromObject(n), &evpnv1alpha1.Network{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("network %s never went: %v", n.Name, err)
		}
	}
}

// expectNothingLeased checks that the subject has neither a lease nor
// claims.
func expectNothingLeased(t *testing.T, c client.Client, ns, machineID, iface string) {
	t.Helper()
	var leases evpnv1alpha1.NetworkLeaseList
	if err := c.List(context.Background(), &leases, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	for _, l := range leases.Items {
		if l.Spec.MachineID == machineID && l.Spec.Interface == iface {
			t.Fatalf("the subject's lease %s: want none", l.Name)
		}
	}
	if claims := claimsOf(t, c, ns, machineID, iface); len(claims) != 0 {
		t.Fatalf("the subject's claims: %+v, want none", claims)
	}
}

// TestPrepareRacingANetworkDeletion: the Network is deleted (its finalizer
// saw no lease) between Prepare's checks and its lease. Prepare notices,
// drops the lease and the claims, and holds the grant: its VNI may go to
// another Network.
func TestPrepareRacingANetworkDeletion(t *testing.T) {
	_, c, ns := hooksFor(t)
	n := newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	h := &Hooks{Client: beforeLease(t, func() { deleteNetwork(t, c, n) }), Reader: c, Fabric: "default"}
	if _, err := h.Prepare(context.Background(), grant(ns, "blue", "m1", "eth0", 1)); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("Prepare racing the Network's deletion: %v, want ErrInvalid", err)
	}
	expectNothingLeased(t, c, ns, "m1", "eth0")
}

// TestPrepareRacingANetworkRecreation: the Network is deleted and created
// again under its name between Prepare's checks and its lease: another
// Network (another UID, maybe another VNI). Prepare notices, and holds
// the grant.
func TestPrepareRacingANetworkRecreation(t *testing.T) {
	_, c, ns := hooksFor(t)
	n := newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	h := &Hooks{Client: beforeLease(t, func() {
		deleteNetwork(t, c, n)
		newNetwork(t, c, ns, "blue", "10.10.0.0/24")
		waitNetwork(t, c, ns, "blue", "Ready", ready)
	}), Reader: c, Fabric: "default"}
	if _, err := h.Prepare(context.Background(), grant(ns, "blue", "m1", "eth0", 1)); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("Prepare racing the Network's recreation: %v, want ErrInvalid", err)
	}
	expectNothingLeased(t, c, ns, "m1", "eth0")
}

// TestPrepareReplacesALeaseOfAnotherNetworkOfTheName: a lease is the
// Network's by owner as well as by name: one left without grants by an
// earlier Network of the same name is dropped, and the subject leased
// on this one (re-review m3; it was held Invalid for good).
func TestPrepareReplacesALeaseOfAnotherNetworkOfTheName(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	n := waitNetwork(t, c, ns, "blue", "Ready", ready)
	old := n.DeepCopy()
	old.UID = "an-earlier-blue"
	lease := &evpnv1alpha1.NetworkLease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: LeaseName("m1", "eth0", "blue"), Labels: map[string]string{evpnv1alpha1.LabelNetwork: "blue"}, OwnerReferences: ownedBy(old)},
		Spec:       evpnv1alpha1.NetworkLeaseSpec{Network: "blue", MachineID: "m1", Interface: "eth0", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2"},
	}
	if err := c.Create(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	prepare(t, h, grant(ns, "blue", "m1", "eth0", 1))
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(lease), lease); err != nil || lease.OwnerReferences[0].UID != n.UID {
		t.Fatalf("lease %+v, %v: want it of this blue", lease.OwnerReferences, err)
	}
}

// TestReleaseRacingAPrepareOfTheSubject: replica R releases a subject's
// last grant (its lease goes) and, between that and deleting the claims,
// replica P prepares the subject's next grant: no lease, so it takes the
// subject's claims as its own and leases them again. R must not delete
// claims a lease uses: the subject ends with a lease and both its claims.
func TestReleaseRacingAPrepareOfTheSubject(t *testing.T) {
	h, c, ns := hooksFor(t)
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	g1, g2 := grant(ns, "blue", "m1", "eth0", 1), grant(ns, "blue", "m1", "eth0", 2)
	first := prepare(t, h, g1)

	_, cfg := kubetest.Start(t)
	direct, err := client.NewWithWatch(cfg, client.Options{Scheme: kubetest.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	var second evpncontext.Context
	p := &Hooks{Client: c, Reader: c, Fabric: "default"}
	racing := interceptor.NewClient(direct, interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*evpnv1alpha1.NetworkAddressClaim); ok {
				once.Do(func() { second = prepare(t, p, g2) })
			}
			return cl.Delete(ctx, obj, opts...)
		},
	})
	r := &Hooks{Client: racing, Reader: racing, Fabric: "default"}
	if err := r.Release(context.Background(), g1); err != nil {
		t.Logf("Release: %v", err) // a retried Release is fine
	}
	if second != first {
		t.Fatalf("the next grant's context %+v, want the subject's %+v", second, first)
	}
	lease := &evpnv1alpha1.NetworkLease{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0", "blue")}, lease); err != nil {
		t.Fatalf("the next grant's lease: %v", err)
	}
	claims := claimsOf(t, c, ns, "m1", "eth0")
	var addrs []string
	for _, cl := range claims {
		addrs = append(addrs, cl.Spec.Address)
	}
	if !slices.Contains(addrs, lease.Spec.IP) || !slices.Contains(addrs, lease.Spec.MAC) {
		t.Fatalf("lease %s/%s has claims of %v: another subject could take its addresses", lease.Spec.IP, lease.Spec.MAC, addrs)
	}
}
