// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
