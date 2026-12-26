// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// deleteGrant deletes na in the API at and waits until it is gone: withdrawn and, in
// central, released.
func deleteGrant(t *testing.T, at client.Client, na *runtimev1alpha1.NetworkAttachment) {
	t.Helper()
	must(t, at.Delete(context.Background(), na))
	gone(t, at, na)
}

func gone(t *testing.T, at client.Client, na *runtimev1alpha1.NetworkAttachment) {
	t.Helper()
	eventually(t, na.Name+" gone", func() bool {
		return apierrors.IsNotFound(at.Get(context.Background(), client.ObjectKeyFromObject(na), &runtimev1alpha1.NetworkAttachment{}))
	})
}

func leaseOf(t *testing.T, m *computev1alpha1.Machine) (*evpnv1alpha1.NetworkLease, error) {
	t.Helper()
	l := &evpnv1alpha1.NetworkLease{}
	return l, central.Client.Get(context.Background(), client.ObjectKey{Namespace: m.Namespace, Name: controller.LeaseName(string(m.UID), "eth0", "blue")}, l)
}

func readyNetwork(t *testing.T, ns, name string) {
	t.Helper()
	must(t, central.Client.Create(context.Background(), &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
	eventually(t, name+" Ready", func() bool {
		n := &evpnv1alpha1.Network{}
		return central.Client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, n) == nil && meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady)
	})
}

// TestRecoveryKeepsTheAddress (final review I1): central recovers a Machine of a lost cell
// into the next assignment, and deletes the grant of the old one before that of the new is
// prepared. The lease stays while the Machine exists, so another Machine
// prepared in between does not take the address, and the new assignment gets
// the same IP and MAC. Once the Machine is deleted its lease is collected.
func TestRecoveryKeepsTheAddress(t *testing.T) {
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	runController(t, ns, false)
	readyNetwork(t, ns, "blue")
	assign := func(m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.NetworkAttachment, evpncontext.Context) {
		t.Helper()
		g := delegate(t, cell, m, epoch)
		c, err := evpncontext.Decode(g.Status.Context)
		must(t, err)
		return g, c
	}
	web := machineOn(t, ns, "web", "blue")
	old, before := assign(web, base)
	deleteGrant(t, central.Client, old)
	if l, err := leaseOf(t, web); err != nil || len(l.Spec.Grants) != 0 {
		t.Fatalf("the lease after the old assignment's grant went: %+v, %v; want it kept without grants", l.Spec, err)
	}
	if _, got := assign(machineOn(t, ns, "other", "blue"), base); got.IP == before.IP {
		t.Fatalf("another Machine took the recovering Machine's address %s", got.IP)
	}
	next, after := assign(web, old.Spec.Delegation.UpToEpoch+1)
	if after != before {
		t.Fatalf("the new assignment's context %+v, want the old one's %+v", after, before)
	}
	deleteGrant(t, central.Client, next)
	must(t, central.Client.Delete(context.Background(), web))
	eventually(t, "the deleted Machine's lease collected", func() bool {
		_, err := leaseOf(t, web)
		return apierrors.IsNotFound(err)
	})
}
