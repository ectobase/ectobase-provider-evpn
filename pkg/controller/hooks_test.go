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
	"github.com/ectobase/ectobase/pkg/poollet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// grant is a central NetworkAttachment as the instance controller makes
// it; the hooks only read it, so it is never stored here.
func grant(ns, network, machineUID, iface string, epoch int64) *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("m.e%d.%s", epoch, iface), UID: types.UID(fmt.Sprintf("%s-e%d-%s", machineUID, epoch, iface)),
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: machineUID, runtimev1alpha1.LabelProvider: "evpn"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", Interface: iface, Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive,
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
	if c1.VNI != uint32(n.Status.VNI) || c1.IP != "10.10.0.2" || c1.PrefixLen != 24 || c1.MTU != 1450 {
		t.Fatalf("context %+v: want VNI %d, 10.10.0.2/24, MTU 1450", c1, n.Status.VNI)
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
	key := client.ObjectKey{Namespace: ns, Name: LeaseName("m1", "eth0")}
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
	if _, err := h.Prepare(context.Background(), bad); !errors.Is(err, poollet.ErrInvalid) {
		t.Fatalf("a ref to another kind: %v, want ErrInvalid", err)
	}
	noLabel := grant(ns, "blue", "m1", "eth0", 1)
	delete(noLabel.Labels, runtimev1alpha1.LabelMachineUID)
	if _, err := h.Prepare(context.Background(), noLabel); !errors.Is(err, poollet.ErrInvalid) {
		t.Fatalf("no machine-uid label: %v, want ErrInvalid", err)
	}
	missing := grant(ns, "nowhere", "m1", "eth0", 1)
	if _, err := h.Prepare(context.Background(), missing); err == nil || errors.Is(err, poollet.ErrInvalid) {
		t.Fatalf("a Network that does not exist (yet): %v, want a transient error", err)
	}
	newNetwork(t, c, ns, "blue", "10.10.0.0/24")
	waitNetwork(t, c, ns, "blue", "Ready", ready)
	newNetwork(t, c, ns, "red", "10.20.0.0/24")
	waitNetwork(t, c, ns, "red", "Ready", ready)
	prepare(t, h, grant(ns, "blue", "m1", "eth0", 1))
	if _, err := h.Prepare(context.Background(), grant(ns, "red", "m1", "eth0", 2)); !errors.Is(err, poollet.ErrInvalid) {
		t.Fatalf("the subject on another network: %v, want ErrInvalid", err)
	}
}
