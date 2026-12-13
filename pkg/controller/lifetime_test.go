// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/poollet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
)

// fakeMachines wants every lease but those of the Machines marked gone.
type fakeMachines struct {
	mu   sync.Mutex
	gone map[string]bool
}

func (f *fakeMachines) Wants(_ context.Context, l *evpnv1alpha1.NetworkLease) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.gone[l.Spec.MachineID], nil
}

func (f *fakeMachines) remove(machineID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gone == nil {
		f.gone = map[string]bool{}
	}
	f.gone[machineID] = true
}

// collecting runs a network controller whose hooks know the Machines, and
// collects leases every 200 ms.
func collecting(t *testing.T, vnis VNIRange) (*Hooks, *fakeMachines, client.Client, string) {
	t.Helper()
	c, cfg := kubetest.Start(t)
	machines := &fakeMachines{}
	h := &Hooks{Client: c, Reader: c, Fabric: "default", Machines: machines}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: kubetest.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := (&NetworkReconciler{Client: mgr.GetClient(), Reader: c, VNIs: vnis, FabricMTU: 1500, ExhaustedRetry: time.Second,
		Hooks: h, CollectInterval: 200 * time.Millisecond}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = mgr.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return h, machines, c, kubetest.Namespace(t, c)
}

// machineGrant is grant with the Machine's name label, as core sets it.
func machineGrant(ns, network, machineUID, iface string, epoch int64) *runtimev1alpha1.NetworkAttachment {
	g := grant(ns, network, machineUID, iface, epoch)
	g.Labels[runtimev1alpha1.LabelMachine] = "machine-" + machineUID
	return g
}

// TestRecoveryKeepsTheAddress: a recovery or an offline migration releases
// the old epoch's grant (core prunes it at once, as a Fence covers it)
// before the new epoch's grant is prepared. While the Machine exists the
// lease stays, so another subject preparing in between does not take its
// address, and the new epoch gets the same IP and MAC.
func TestRecoveryKeepsTheAddress(t *testing.T) {
	h, _, c, ns := collecting(t, VNIRange{First: 500, Last: 509})
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	e1 := machineGrant(ns, "blue", "m1", "eth0", 1)
	before := prepare(t, h, e1)
	if err := h.Release(context.Background(), e1); err != nil {
		t.Fatal(err)
	}
	lease := &evpnv1alpha1.NetworkLease{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0")}, lease); err != nil || len(lease.Spec.Grants) != 0 || lease.Spec.Machine != "machine-m1" {
		t.Fatalf("lease after the old epoch's Release: %+v, %v; want it kept, without grants, naming its Machine", lease.Spec, err)
	}
	if other := prepare(t, h, machineGrant(ns, "blue", "m2", "eth0", 1)); other.IP == before.IP {
		t.Fatalf("another subject took the recovering subject's address %s", other.IP)
	}
	if after := prepare(t, h, machineGrant(ns, "blue", "m1", "eth0", 2)); after != before {
		t.Fatalf("the new epoch's context %+v, want the old one's %+v", after, before)
	}
}

// TestALeaseGoesWithItsMachine: a lease without grants whose Machine is
// gone (or being deleted, or no longer has the interface on the Network)
// is collected, with its claims, by the Network controller.
func TestALeaseGoesWithItsMachine(t *testing.T) {
	h, machines, c, ns := collecting(t, VNIRange{First: 510, Last: 519})
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	e1 := machineGrant(ns, "blue", "m1", "eth0", 1)
	prepare(t, h, e1)
	if err := h.Release(context.Background(), e1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second) // several collection passes
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0")}, &evpnv1alpha1.NetworkLease{}); err != nil {
		t.Fatalf("the lease of a live Machine was collected: %v", err)
	}
	machines.remove("m1")
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0")}, &evpnv1alpha1.NetworkLease{})
		if apierrors.IsNotFound(err) && len(claimsOf(t, c, ns, "m1", "eth0")) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the lease of a gone Machine stays (%v), claims %+v", err, claimsOf(t, c, ns, "m1", "eth0"))
		}
	}
}

// TestReleaseDropsTheLeaseOfAGoneMachine: the last grant's Release of a
// Machine that is gone drops the lease and its claims at once.
func TestReleaseDropsTheLeaseOfAGoneMachine(t *testing.T) {
	h, machines, c, ns := collecting(t, VNIRange{First: 520, Last: 529})
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	e1 := machineGrant(ns, "blue", "m1", "eth0", 1)
	prepare(t, h, e1)
	machines.remove("m1")
	if err := h.Release(context.Background(), e1); err != nil {
		t.Fatal(err)
	}
	expectNothingLeased(t, c, ns, "m1", "eth0")
}

// TestADeletedNetworkWaitsForItsMachines: a Network being deleted keeps a
// lease its Machine still wants, grants or not, and goes once the Machine
// is gone.
func TestADeletedNetworkWaitsForItsMachines(t *testing.T) {
	h, machines, c, ns := collecting(t, VNIRange{First: 530, Last: 539})
	n := newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	e1 := machineGrant(ns, "blue", "m1", "eth0", 1)
	prepare(t, h, e1)
	if err := h.Release(context.Background(), e1); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	waitNetwork(t, c, ns, "blue", "held by its finalizer", func(n *evpnv1alpha1.Network) bool { return !n.DeletionTimestamp.IsZero() })
	machines.remove("m1")
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(n), &evpnv1alpha1.Network{}); apierrors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the network stays after its last Machine went")
		}
	}
	expectNothingLeased(t, c, ns, "m1", "eth0")
}

// TestADeletedNetworkStillTakesItsMachinesNewGrants (final review I4): a
// Machine on a Network being deleted can still be recovered or migrated:
// Prepare takes a new grant of a subject leased on the Network already,
// and refuses only new subjects.
func TestADeletedNetworkStillTakesItsMachinesNewGrants(t *testing.T) {
	h, _, c, ns := collecting(t, VNIRange{First: 540, Last: 549})
	n := newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	e1 := machineGrant(ns, "blue", "m1", "eth0", 1)
	before := prepare(t, h, e1)
	if err := h.Release(context.Background(), e1); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	waitNetwork(t, c, ns, "blue", "being deleted", func(n *evpnv1alpha1.Network) bool { return !n.DeletionTimestamp.IsZero() })
	if after := prepare(t, h, machineGrant(ns, "blue", "m1", "eth0", 2)); after != before {
		t.Fatalf("the recovered epoch's context %+v, want %+v", after, before)
	}
	if _, err := h.Prepare(context.Background(), machineGrant(ns, "blue", "m2", "eth0", 1)); !errors.Is(err, poollet.ErrInvalid) {
		t.Fatalf("a new subject on a Network being deleted: %v, want ErrInvalid", err)
	}
	expectNothingLeased(t, c, ns, "m2", "eth0")
}
