// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// Machines tells whether a lease's Machine still wants it.
type Machines interface {
	// Wants reports whether the lease's Machine (spec.machine, in the
	// lease's namespace) exists with the lease's UID (spec.machineID), is
	// not being deleted, and still has the lease's interface on the lease's
	// Network.
	Wants(ctx context.Context, lease *evpnv1alpha1.NetworkLease) (bool, error)
}

// MachineReader reads the Machines of central, uncached: a lease is
// dropped only on what the apiserver shows.
type MachineReader struct {
	Reader client.Reader
}

// Wants implements Machines. A lease without spec.machine is wanted by
// none.
func (m MachineReader) Wants(ctx context.Context, lease *evpnv1alpha1.NetworkLease) (bool, error) {
	if lease.Spec.Machine == "" {
		return false, nil
	}
	machine := &computev1alpha1.Machine{}
	err := m.Reader.Get(ctx, client.ObjectKey{Namespace: lease.Namespace, Name: lease.Spec.Machine}, machine)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if string(machine.UID) != lease.Spec.MachineID || !machine.DeletionTimestamp.IsZero() {
		return false, nil
	}
	return slices.ContainsFunc(machine.Spec.Interfaces, func(i computev1alpha1.MachineInterface) bool {
		ref := i.Attachment.Ref
		return i.Name == lease.Spec.Interface && ref != nil && ref.APIGroup == evpnv1alpha1.Group && ref.Kind == evpnv1alpha1.KindNetwork && ref.Name == lease.Spec.Network
	}), nil
}
