// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/poollet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/ipam"
)

// Hooks are the evpn provider's networkpoollet hooks.
type Hooks struct {
	// Client writes the leases; Reader reads them and the Networks,
	// uncached.
	Client client.Client
	Reader client.Reader
	// Fabric is the value of the evpn.ectobase.dev/fabric label of the
	// MachinePools whose hosts run the agent.
	Fabric string

	// mu serializes Prepare and Release: two subjects never get one
	// address (one controller leads).
	mu sync.Mutex
}

// Constrain: a MachinePool of the fabric, live migration allowed.
func (h *Hooks) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return []metav1.LabelSelector{{MatchLabels: map[string]string{evpnv1alpha1.LabelFabric: h.Fabric}}}, true, nil
}

// LeaseName is the NetworkLease of a subject: <machine UID>.<interface>.
func LeaseName(machineID, iface string) string { return machineID + "." + iface }

// subject returns a grant's network subject.
func subject(g *runtimev1alpha1.NetworkAttachment) (string, string, error) {
	id := g.Labels[runtimev1alpha1.LabelMachineUID]
	if id == "" || g.Spec.Interface == "" {
		return "", "", fmt.Errorf("%w: grant %s has no %s label or no interface", poollet.ErrInvalid, g.Name, runtimev1alpha1.LabelMachineUID)
	}
	return id, g.Spec.Interface, nil
}

// network returns the Ready Network a grant attaches to. A ref that names
// no Network is invalid; a Network missing or without its VNI yet is
// retried.
func (h *Hooks) network(ctx context.Context, g *runtimev1alpha1.NetworkAttachment) (*evpnv1alpha1.Network, netip.Prefix, error) {
	ref := g.Spec.BackendRef
	if ref == nil || ref.APIGroup != evpnv1alpha1.Group || ref.Kind != evpnv1alpha1.KindNetwork || ref.Name == "" {
		return nil, netip.Prefix{}, fmt.Errorf("%w: the interface's attachment must reference a %s.%s", poollet.ErrInvalid, evpnv1alpha1.KindNetwork, evpnv1alpha1.Group)
	}
	n := &evpnv1alpha1.Network{}
	if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: g.Namespace, Name: ref.Name}, n); err != nil {
		return nil, netip.Prefix{}, fmt.Errorf("network %s: %w", ref.Name, err)
	}
	if !n.DeletionTimestamp.IsZero() {
		return nil, netip.Prefix{}, fmt.Errorf("%w: network %s is being deleted", poollet.ErrInvalid, n.Name)
	}
	if n.Status.VNI == 0 || n.Status.MTU == 0 {
		return nil, netip.Prefix{}, fmt.Errorf("network %s has no VNI yet", n.Name)
	}
	cidr, err := netip.ParsePrefix(n.Spec.CIDR)
	if err != nil {
		return nil, netip.Prefix{}, fmt.Errorf("%w: network %s: %v", poollet.ErrInvalid, n.Name, err)
	}
	return n, cidr.Masked(), nil
}

// Prepare allocates the subject's lease on the grant's Network, or adds
// the grant to it (a migration target, a new epoch), and returns the
// context: the VNI, the lease's MAC and address, the prefix length and the
// MTU. Every epoch of a subject gets the same MAC and address.
func (h *Hooks) Prepare(ctx context.Context, g *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	machineID, iface, err := subject(g)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	n, cidr, err := h.network(ctx, g)
	if err != nil {
		return nil, err
	}
	lease := &evpnv1alpha1.NetworkLease{}
	err = h.Reader.Get(ctx, client.ObjectKey{Namespace: g.Namespace, Name: LeaseName(machineID, iface)}, lease)
	switch {
	case apierrors.IsNotFound(err):
		if lease, err = h.allocate(ctx, n, cidr, machineID, iface, string(g.UID)); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	case lease.Spec.Network != n.Name:
		return nil, fmt.Errorf("%w: interface %s is leased on network %s", poollet.ErrInvalid, iface, lease.Spec.Network)
	case !slices.Contains(lease.Spec.Grants, string(g.UID)):
		lease.Spec.Grants = append(lease.Spec.Grants, string(g.UID))
		if err := h.Client.Update(ctx, lease); err != nil {
			return nil, err
		}
	}
	return evpncontext.Context{
		VNI: uint32(n.Status.VNI), MAC: lease.Spec.MAC, IP: lease.Spec.IP, PrefixLen: cidr.Bits(), MTU: uint32(n.Status.MTU),
	}.Encode(), nil
}

// allocate creates the subject's lease, owned by the Network.
func (h *Hooks) allocate(ctx context.Context, n *evpnv1alpha1.Network, cidr netip.Prefix, machineID, iface, grant string) (*evpnv1alpha1.NetworkLease, error) {
	var list evpnv1alpha1.NetworkLeaseList
	if err := h.Reader.List(ctx, &list, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return nil, err
	}
	taken := make([]ipam.Lease, 0, len(list.Items))
	for _, l := range list.Items {
		ip, err := netip.ParseAddr(l.Spec.IP)
		if err != nil {
			return nil, fmt.Errorf("lease %s: %w", l.Name, err)
		}
		taken = append(taken, ipam.Lease{MAC: l.Spec.MAC, IP: ip})
	}
	got, err := ipam.Allocate(cidr, machineID+"/"+iface, taken)
	if err != nil {
		return nil, fmt.Errorf("network %s: %w", n.Name, err)
	}
	lease := &evpnv1alpha1.NetworkLease{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: n.Namespace, Name: LeaseName(machineID, iface),
			Labels:          map[string]string{evpnv1alpha1.LabelNetwork: n.Name},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: evpnv1alpha1.GroupVersion.String(), Kind: evpnv1alpha1.KindNetwork, Name: n.Name, UID: n.UID, BlockOwnerDeletion: ptr.To(true)}},
		},
		Spec: evpnv1alpha1.NetworkLeaseSpec{Network: n.Name, MachineID: machineID, Interface: iface, MAC: got.MAC, IP: got.IP.String(), Grants: []string{grant}},
	}
	if err := h.Client.Create(ctx, lease); err != nil {
		return nil, err
	}
	return lease, nil
}

// Release removes the grant from its subject's lease, and the lease with
// its last grant.
func (h *Hooks) Release(ctx context.Context, g *runtimev1alpha1.NetworkAttachment) error {
	machineID, iface, err := subject(g)
	if err != nil {
		return nil // Prepare never leased anything for it
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	lease := &evpnv1alpha1.NetworkLease{}
	if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: g.Namespace, Name: LeaseName(machineID, iface)}, lease); err != nil {
		return client.IgnoreNotFound(err)
	}
	grants := slices.DeleteFunc(slices.Clone(lease.Spec.Grants), func(s string) bool { return s == string(g.UID) })
	switch {
	case len(grants) == len(lease.Spec.Grants):
		return nil
	case len(grants) == 0:
		err := h.Client.Delete(ctx, lease, client.Preconditions{UID: &lease.UID, ResourceVersion: &lease.ResourceVersion})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	default:
		lease.Spec.Grants = grants
		return h.Client.Update(ctx, lease)
	}
}
