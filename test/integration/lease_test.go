// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
)

// machineOn creates the Machine name with the interface eth0 on network.
func machineOn(t *testing.T, ns, name, network string) *computev1alpha1.Machine {
	t.Helper()
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			Interfaces: []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{
				ClassName: centraltest.NetworkClass, Ref: &computev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: network},
			}}},
		},
	}
	must(t, central.Client.Create(context.Background(), m))
	return m
}

// machineGrant creates, as core would, the placed grant of m's eth0 at
// epoch.
func machineGrant(t *testing.T, m *computev1alpha1.Machine, epoch int64, network string) *runtimev1alpha1.NetworkAttachment {
	t.Helper()
	instance, err := centraltest.EnsureInstance(context.Background(), central.Client, m.Namespace, fmt.Sprintf("%s.e%d", m.Name, epoch), centraltest.CellA())
	must(t, err)
	plugin, err := central.PluginRef(context.Background())
	must(t, err)
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d.eth0", m.Name, epoch), Labels: map[string]string{
			runtimev1alpha1.LabelProvider: "evpn.ectobase.dev", runtimev1alpha1.LabelMachine: m.Name,
			runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
		}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", PluginRef: plugin, InstanceName: fmt.Sprintf("%s.e%d", m.Name, epoch), InstanceUID: instance, Interface: "eth0", Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive,
			BackendRef: &runtimev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: network},
			CellRef:    centraltest.CellA(),
		},
	}
	must(t, central.Client.Create(context.Background(), na))
	return na
}

// deleteGrant deletes na and waits until it is gone: withdrawn and
// released.
func deleteGrant(t *testing.T, na *runtimev1alpha1.NetworkAttachment) {
	t.Helper()
	must(t, central.Client.Delete(context.Background(), na))
	eventually(t, na.Name+" gone", func() bool {
		return apierrors.IsNotFound(central.Client.Get(context.Background(), client.ObjectKeyFromObject(na), &runtimev1alpha1.NetworkAttachment{}))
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

// TestRecoveryKeepsTheAddress (final review I1): core prunes a recovered
// Machine's old grant (a Fence covers it) before the new epoch's grant is
// prepared. The lease stays while the Machine exists, so another Machine
// prepared in between does not take the address, and the new epoch gets
// the same IP and MAC. Once the Machine is deleted its lease is collected.
func TestRecoveryKeepsTheAddress(t *testing.T) {
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	runController(t, ns, false)
	readyNetwork(t, ns, "blue")
	web := machineOn(t, ns, "web", "blue")
	e1 := machineGrant(t, web, 1, "blue")
	before := readyContext(t, e1)
	deleteGrant(t, e1)
	if l, err := leaseOf(t, web); err != nil || len(l.Spec.Grants) != 0 {
		t.Fatalf("the lease after the old epoch's grant went: %+v, %v; want it kept without grants", l.Spec, err)
	}
	other := machineGrant(t, machineOn(t, ns, "other", "blue"), 1, "blue")
	if got := readyContext(t, other); got.IP == before.IP {
		t.Fatalf("another Machine took the recovering Machine's address %s", got.IP)
	}
	e2 := machineGrant(t, web, 2, "blue")
	if after := readyContext(t, e2); after != before {
		t.Fatalf("the new epoch's context %+v, want the old one's %+v", after, before)
	}
	deleteGrant(t, e2)
	must(t, central.Client.Delete(context.Background(), web))
	eventually(t, "the deleted Machine's lease collected", func() bool {
		_, err := leaseOf(t, web)
		return apierrors.IsNotFound(err)
	})
}
