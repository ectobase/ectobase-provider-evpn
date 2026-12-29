// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"fmt"
	"maps"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// Iface is the one interface of the tests' Machines.
const Iface = "eth0"

// CreateMachine creates the Machine namespace/name with its interface on network, and a
// volume, which nothing here looks for. evpn takes no delegation of a Machine that
// central does not have.
func (c *Central) CreateMachine(ctx context.Context, namespace, name, network string) (*computev1alpha1.Machine, error) {
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			Interfaces: []computev1alpha1.MachineInterface{{Name: Iface, Attachment: computev1alpha1.NetworkAttachmentSource{
				ClassName: NetworkClass, Ref: &computev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: network},
			}}},
			Volumes: []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: name}}},
		},
	}
	return m, c.Client.Create(ctx, m)
}

// Delegate gives the cell m, of CreateMachine, for the epochs after epoch, as central's
// controllers do: in central, the assignment <machine>.e<epoch>, and its grant, which it
// returns. Only the cell runs the Machine (Run). The delegation ends as the grant is deleted.
func (s *Site) Delegate(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*runtimev1alpha1.NetworkAttachment, error) {
	namespace, machine, uid := m.Namespace, m.Name, m.UID
	plugin, err := s.central.PluginRef(ctx)
	if err != nil {
		return nil, err
	}
	c, cell, upTo := s.central.Client, s.Cell, &runtimev1alpha1.EpochDelegation{UpToEpoch: epoch + runtimev1alpha1.DelegatedEpochs}
	asg := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: runName(machine, epoch), Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: uid}, Epoch: epoch,
			Role: runtimev1alpha1.RoleAssignment, CellRef: &cell, Delegation: upTo, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
	}
	if err := c.Create(ctx, asg); err != nil {
		return nil, fmt.Errorf("the assignment %s: %w", asg.Name, err)
	}
	asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive, Subjects: &runtimev1alpha1.DelegatedSubjects{Plugins: plugins(upTo.UpToEpoch)}}
	if err := c.Status().Update(ctx, asg); err != nil {
		return nil, fmt.Errorf("the subjects of the assignment %s: %w", asg.Name, err)
	}
	grant := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: asg.Name + "." + Iface, Labels: machineLabels(machine, uid, epoch)},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: NetworkClass, PluginRef: plugin, InstanceName: asg.Name, InstanceUID: asg.UID, Interface: Iface, CellRef: &cell,
			Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo,
			BackendRef: &runtimev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: m.Spec.Interfaces[0].Attachment.Ref.Name},
		},
	}
	grant.Labels[runtimev1alpha1.LabelProvider] = version.Provider
	if err := c.Create(ctx, grant); err != nil {
		return nil, fmt.Errorf("the grant %s: %w", grant.Name, err)
	}
	return grant, nil
}

// Deliver reads grant, of Delegate, and once evpn took the delegation puts the copy of it
// into the cell, as the cell agent does, and reports true.
func (s *Site) Deliver(ctx context.Context, grant *runtimev1alpha1.NetworkAttachment) (bool, error) {
	if err := s.central.Client.Get(ctx, client.ObjectKeyFromObject(grant), grant); err != nil {
		return false, err
	}
	if grant.Status.Phase != runtimev1alpha1.GrantPhaseReady || !meta.IsStatusConditionTrue(grant.Status.Conditions, runtimev1alpha1.ConditionDelegated) {
		return false, nil
	}
	if err := s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: grant.Namespace}}); client.IgnoreAlreadyExists(err) != nil {
		return false, err
	}
	c := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: grant.Namespace, Name: grant.Name, Labels: maps.Clone(grant.Labels)}, Spec: *grant.Spec.DeepCopy()}
	c.Labels[runtimev1alpha1.LabelCentralUID] = string(grant.UID)
	if err := s.Create(ctx, c); err != nil {
		return false, fmt.Errorf("the copy of %s: %w", grant.Name, err)
	}
	c.Status.Phase, c.Status.Context = runtimev1alpha1.GrantPhaseReady, grant.Status.Context
	return true, s.Status().Update(ctx, c)
}

// Run creates in the cell, as its lifecycle controller does, the grant of the run at
// epoch, in mode, of the Machine that grant (Deliver) is of.
func (s *Site) Run(ctx context.Context, grant *runtimev1alpha1.NetworkAttachment, epoch int64, mode runtimev1alpha1.GrantMode) (*runtimev1alpha1.NetworkAttachment, error) {
	name := runName(grant.Labels[runtimev1alpha1.LabelMachine], epoch)
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: grant.Namespace, Name: name + "." + Iface, Labels: maps.Clone(grant.Labels),
			Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider}},
		Spec: *grant.Spec.DeepCopy(),
	}
	na.Labels[runtimev1alpha1.LabelEpoch] = strconv.FormatInt(epoch, 10)
	na.Spec.InstanceName, na.Spec.InstanceUID, na.Spec.Epoch, na.Spec.Mode, na.Spec.Delegation = name, types.UID("i-"+name), epoch, mode, nil
	na.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: grant.Spec.InstanceName, UID: grant.Spec.InstanceUID, GrantUID: grant.UID}
	if err := s.Create(ctx, na); err != nil {
		return nil, fmt.Errorf("the grant %s in the cell: %w", na.Name, err)
	}
	return na, nil
}

// Bind reports in the cell that na, of Run, was committed to host and plumbed there
// with binding, as the cell's scheduler and the host's computelet do.
func (s *Site) Bind(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, host string, binding []byte) error {
	at := hostRef(host)
	obj := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(runtimeac.NetworkAttachmentStatus().
		WithBinding(runtimeac.NetworkBinding().WithData(binding...).WithEpoch(na.Spec.Epoch)).
		WithHostBinding(runtimeac.HostBinding().WithRevision(1).WithInstanceUID(na.Spec.InstanceUID).WithMachineEpoch(na.Spec.Epoch).
			WithHostRef(runtimeac.HostReference().WithName(at.Name).WithUID(at.UID).WithGeneration(at.Generation))))
	return s.Status().Apply(ctx, obj, client.FieldOwner("cell"), client.ForceOwnership)
}

// Fence creates in the cell, as its lifecycle controller does, the Fence of the run at
// epoch of the Machine that grant is of, whose host was lost at addresses.
func (s *Site) Fence(ctx context.Context, grant *runtimev1alpha1.NetworkAttachment, epoch int64, addresses ...string) (*runtimev1alpha1.Fence, error) {
	machine, uid := grant.Labels[runtimev1alpha1.LabelMachine], types.UID(grant.Labels[runtimev1alpha1.LabelMachineUID])
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: grant.Namespace, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: machine, UID: uid}, epoch), Labels: machineLabels(machine, uid, epoch)},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: uid}, Epoch: epoch, Reason: runtimev1alpha1.FenceReasonHostLost,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: grant.Spec.InstanceName, UID: grant.Spec.InstanceUID},
			Network:       &runtimev1alpha1.FenceNetwork{MachineUID: uid, Plugins: plugins(epoch)},
			Enforcers:     []string{version.Provider}, HostAddresses: addresses,
			HostExclusionRequired: true,
		},
	}
	if err := s.Create(ctx, f); err != nil {
		return nil, fmt.Errorf("the Fence %s in the cell: %w", f.Name, err)
	}
	return f, nil
}

func runName(machine string, epoch int64) string { return fmt.Sprintf("%s.e%d", machine, epoch) }

func plugins(upToEpoch int64) []runtimev1alpha1.FenceNetworkPlugin {
	return []runtimev1alpha1.FenceNetworkPlugin{{Plugin: version.Provider, Interfaces: []runtimev1alpha1.FenceInterface{{Name: Iface, UpToEpoch: upToEpoch}}}}
}

func machineLabels(machine string, uid types.UID, epoch int64) map[string]string {
	return map[string]string{runtimev1alpha1.LabelMachine: machine, runtimev1alpha1.LabelMachineUID: string(uid), runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10)}
}
