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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/ipam"
)

// Hooks are the evpn provider's networkprovider hooks.
type Hooks struct {
	// Client writes the leases; Reader reads them and the Networks,
	// uncached.
	Client client.Client
	Reader client.Reader
	// Fabric is the value of the evpn.ectobase.dev/fabric label of the
	// ComputeCells whose hosts run the agent.
	Fabric string
	// Machines tells whether a lease's Machine still wants it. Nil: none
	// does, and a lease goes with its last grant.
	Machines Machines

	// mu serializes Prepare and Release within this replica: a fast path
	// that keeps its own Prepares from racing for one candidate. Uniqueness
	// across replicas (a leader handover) is the claims' (allocate).
	mu sync.Mutex
}

// Constrain: a ComputeCell of the fabric, live migration allowed.
func (h *Hooks) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return []metav1.LabelSelector{{MatchLabels: map[string]string{evpnv1alpha1.LabelFabric: h.Fabric}}}, true, nil
}

// LeaseName is the NetworkLease of a subject on a Network: <machine
// UID>.<interface>.<network>. One per Network: an interface that moves to
// another Network by a live migration has the target's lease there while
// the source keeps its own.
func LeaseName(machineID, iface, network string) string {
	return machineID + "." + iface + "." + network
}

// legacyLeaseName is the name of a lease made before leases were per
// Network: <machine UID>.<interface>. It is still found, for its Network.
func legacyLeaseName(machineID, iface string) string { return machineID + "." + iface }

// leaseOf reads, uncached, the subject's lease on network: by its name, or
// by the legacy name if that lease is of network. NotFound if none.
func (h *Hooks) leaseOf(ctx context.Context, ns, machineID, iface, network string) (*evpnv1alpha1.NetworkLease, error) {
	lease := &evpnv1alpha1.NetworkLease{}
	err := h.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: LeaseName(machineID, iface, network)}, lease)
	if !apierrors.IsNotFound(err) {
		return lease, err
	}
	legacy := &evpnv1alpha1.NetworkLease{}
	if lerr := h.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: legacyLeaseName(machineID, iface)}, legacy); lerr == nil && legacy.Spec.Network == network {
		return legacy, nil
	} else if lerr != nil && !apierrors.IsNotFound(lerr) {
		return nil, lerr
	}
	return lease, err
}

// subject returns a grant's network subject.
func subject(g *runtimev1alpha1.NetworkAttachment) (string, string, error) {
	id := g.Labels[runtimev1alpha1.LabelMachineUID]
	if id == "" || g.Spec.Interface == "" {
		return "", "", fmt.Errorf("%w: grant %s has no %s label or no interface", computelet.ErrInvalid, g.Name, runtimev1alpha1.LabelMachineUID)
	}
	return id, g.Spec.Interface, nil
}

// network returns the Ready Network a grant attaches to. A ref that names
// no Network is invalid; a Network missing or without its VNI yet is
// retried. It may be being deleted: Prepare then takes new grants of the
// subjects leased on it only.
func (h *Hooks) network(ctx context.Context, g *runtimev1alpha1.NetworkAttachment) (*evpnv1alpha1.Network, netip.Prefix, error) {
	ref := g.Spec.BackendRef
	if ref == nil || ref.APIGroup != evpnv1alpha1.Group || ref.Kind != evpnv1alpha1.KindNetwork || ref.Name == "" {
		return nil, netip.Prefix{}, fmt.Errorf("%w: the interface's attachment must reference a %s.%s", computelet.ErrInvalid, evpnv1alpha1.KindNetwork, evpnv1alpha1.Group)
	}
	n := &evpnv1alpha1.Network{}
	if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: g.Namespace, Name: ref.Name}, n); err != nil {
		return nil, netip.Prefix{}, fmt.Errorf("network %s: %w", ref.Name, err)
	}
	if n.Status.VNI == 0 || n.Status.MTU == 0 || !meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady) {
		return nil, netip.Prefix{}, fmt.Errorf("network %s is not ready: no VNI yet, or not its own", n.Name)
	}
	cidr, err := netip.ParsePrefix(n.Spec.CIDR)
	if err != nil {
		return nil, netip.Prefix{}, fmt.Errorf("%w: network %s: %v", computelet.ErrInvalid, n.Name, err)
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
	lease, err := h.leaseOf(ctx, g.Namespace, machineID, iface, n.Name)
	if err == nil && !leasedOn(lease, n) {
		// A lease of an earlier Network of this name (another UID): it goes
		// first.
		if err := h.leave(ctx, lease, n); err != nil {
			return nil, err
		}
		err = apierrors.NewNotFound(evpnv1alpha1.GroupVersion.WithResource("networkleases").GroupResource(), lease.Name)
	}
	if apierrors.IsNotFound(err) && !n.DeletionTimestamp.IsZero() {
		// A Network being deleted takes no new subject; one leased on it
		// already (a recovery, a migration) gets its new grant.
		return nil, fmt.Errorf("%w: network %s is being deleted", computelet.ErrInvalid, n.Name)
	}
	if apierrors.IsNotFound(err) {
		var created bool
		if lease, created, err = h.allocate(ctx, n, cidr, machineID, iface, g); err == nil && created {
			if err = h.unlessGone(ctx, n, lease); err == nil {
				err = h.bindClaims(ctx, n, lease)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if !leasedOn(lease, n) {
		return nil, fmt.Errorf("interface %s was leased on network %s meanwhile, not on this one (uid %s): retried", iface, lease.Spec.Network, n.UID)
	}
	machine := g.Labels[runtimev1alpha1.LabelMachine]
	if !slices.Contains(lease.Spec.Grants, string(g.UID)) || lease.Spec.Machine == "" && machine != "" {
		if !slices.Contains(lease.Spec.Grants, string(g.UID)) {
			lease.Spec.Grants = append(lease.Spec.Grants, string(g.UID))
		}
		if lease.Spec.Machine == "" {
			lease.Spec.Machine = machine
		}
		if err := h.Client.Update(ctx, lease); err != nil {
			return nil, err
		}
	}
	return evpncontext.Context{
		Network: string(n.UID), VNI: uint32(n.Status.VNI), MAC: lease.Spec.MAC, IP: lease.Spec.IP, PrefixLen: cidr.Bits(), MTU: uint32(n.Status.MTU),
	}.Encode(), nil
}

// allocate claims an IP and a MAC on the Network for the subject and
// creates its lease, owned by the Network. The claims make the addresses
// unique however many replicas allocate at once: a claim another subject
// holds is skipped for the next candidate; one the subject holds already
// (a Prepare that failed before its lease) is its address. When another
// replica created the subject's lease meanwhile, that lease is returned
// and the subject's claims that it does not use are dropped.
func (h *Hooks) allocate(ctx context.Context, n *evpnv1alpha1.Network, cidr netip.Prefix, machineID, iface string, g *runtimev1alpha1.NetworkAttachment) (lease *evpnv1alpha1.NetworkLease, created bool, err error) {
	var list evpnv1alpha1.NetworkAddressClaimList
	if err := h.Reader.List(ctx, &list, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return nil, false, err
	}
	var taken []ipam.Lease
	var mac, ip string
	for _, c := range list.Items {
		switch {
		case !c.Holds(machineID, iface) && c.Spec.Kind == evpnv1alpha1.AddressMAC:
			taken = append(taken, ipam.Lease{MAC: c.Spec.Address})
		case !c.Holds(machineID, iface):
			a, err := netip.ParseAddr(c.Spec.Address)
			if err != nil {
				return nil, false, fmt.Errorf("claim %s: %w", c.Name, err)
			}
			taken = append(taken, ipam.Lease{IP: a})
		case c.Spec.Kind == evpnv1alpha1.AddressMAC && mac == "":
			mac = c.Spec.Address
		case c.Spec.Kind == evpnv1alpha1.AddressIP && ip == "":
			ip = c.Spec.Address
		}
	}
	for mac == "" || ip == "" {
		got, err := ipam.Allocate(cidr, machineID+"/"+iface, taken)
		if err != nil {
			return nil, false, fmt.Errorf("network %s: %w", n.Name, err)
		}
		if mac == "" {
			if ok, err := h.claim(ctx, n, evpnv1alpha1.AddressMAC, got.MAC, machineID, iface); err != nil {
				return nil, false, err
			} else if ok {
				mac = got.MAC
			} else {
				taken = append(taken, ipam.Lease{MAC: got.MAC})
			}
		}
		if ip == "" {
			if ok, err := h.claim(ctx, n, evpnv1alpha1.AddressIP, got.IP.String(), machineID, iface); err != nil {
				return nil, false, err
			} else if ok {
				ip = got.IP.String()
			} else {
				taken = append(taken, ipam.Lease{IP: got.IP})
			}
		}
	}
	lease = &evpnv1alpha1.NetworkLease{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: n.Namespace, Name: LeaseName(machineID, iface, n.Name),
			Labels:          map[string]string{evpnv1alpha1.LabelNetwork: n.Name},
			OwnerReferences: ownedBy(n),
		},
		Spec: evpnv1alpha1.NetworkLeaseSpec{Network: n.Name, MachineID: machineID, Interface: iface, Machine: g.Labels[runtimev1alpha1.LabelMachine], MAC: mac, IP: ip, Grants: []string{string(g.UID)}},
	}
	created = true
	if err := h.Client.Create(ctx, lease); apierrors.IsAlreadyExists(err) {
		// Another replica leased the subject meanwhile: its lease wins.
		created = false
		if err := h.Reader.Get(ctx, client.ObjectKeyFromObject(lease), lease); err != nil {
			return nil, false, err
		}
	} else if err != nil {
		return nil, false, err
	}
	// Claims the lease does not use: another replica's for this subject.
	return lease, created, h.dropClaims(ctx, n.Namespace, machineID, iface, n.Name, lease)
}

// unlessGone checks, after Prepare created the lease, that its Network is
// still the one Prepare read: not deleted, not being deleted, not deleted
// and created again (another UID). The Network's finalizer lets it go
// once it sees no lease; a lease created after that check would outlive
// the Network and keep its VNI in a grant's context, which another Network
// may get. Reading the Network after the lease closes that: either the
// finalizer saw the lease, or Prepare sees the deletion. Then the lease
// and the subject's claims go, and the grant is held (ErrInvalid).
func (h *Hooks) unlessGone(ctx context.Context, n *evpnv1alpha1.Network, lease *evpnv1alpha1.NetworkLease) error {
	now := &evpnv1alpha1.Network{}
	err := h.Reader.Get(ctx, client.ObjectKeyFromObject(n), now)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil && now.UID == n.UID && now.DeletionTimestamp.IsZero() {
		return nil
	}
	if err := h.Client.Delete(ctx, lease, client.Preconditions{UID: &lease.UID}); client.IgnoreNotFound(err) != nil {
		return err
	}
	if err := h.dropClaims(ctx, n.Namespace, lease.Spec.MachineID, lease.Spec.Interface, n.Name, nil); err != nil {
		return err
	}
	return fmt.Errorf("%w: network %s was deleted while the interface was leased on it", computelet.ErrInvalid, n.Name)
}

// claim creates the claim of an address for the subject, and reports
// whether the subject holds it: false when another subject does.
func (h *Hooks) claim(ctx context.Context, n *evpnv1alpha1.Network, kind evpnv1alpha1.AddressKind, addr, machineID, iface string) (bool, error) {
	c := &evpnv1alpha1.NetworkAddressClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: n.Namespace, Name: evpnv1alpha1.ClaimName(n.Name, kind, addr),
			Labels:          map[string]string{evpnv1alpha1.LabelNetwork: n.Name, evpnv1alpha1.LabelSubject: evpnv1alpha1.SubjectLabel(machineID, iface)},
			OwnerReferences: ownedBy(n),
		},
		Spec: evpnv1alpha1.NetworkAddressClaimSpec{Network: n.Name, Kind: kind, Address: addr, MachineID: machineID, Interface: iface},
	}
	err := h.Client.Create(ctx, c)
	if !apierrors.IsAlreadyExists(err) {
		return err == nil, err
	}
	if err := h.Reader.Get(ctx, client.ObjectKeyFromObject(c), c); err != nil {
		return false, err // gone again: the next Prepare retries
	}
	return c.Holds(machineID, iface), nil
}

// dropClaims deletes the subject's claims, but those of keep (nil: all).
// Each delete is conditional on the claim's resourceVersion as listed: a
// claim a Prepare bound to its lease meanwhile (bindClaims) stays, and the
// call fails, to be retried.
func (h *Hooks) dropClaims(ctx context.Context, ns, machineID, iface, network string, keep *evpnv1alpha1.NetworkLease) error {
	list, err := h.subjectClaims(ctx, ns, machineID, iface, network)
	if err != nil {
		return err
	}
	return h.deleteClaims(ctx, list, keep)
}

// dropUnleased deletes the subject's claims that its lease, if it has one
// (again: a Prepare on another replica), does not use. The claims are
// listed before the lease is read, so a lease created after the read
// bound its claims after the listing, and their deletes fail.
func (h *Hooks) dropUnleased(ctx context.Context, ns, machineID, iface, network string) error {
	list, err := h.subjectClaims(ctx, ns, machineID, iface, network)
	if err != nil {
		return err
	}
	lease, err := h.leaseOf(ctx, ns, machineID, iface, network)
	if apierrors.IsNotFound(err) {
		lease = nil
	} else if err != nil {
		return err
	}
	return h.deleteClaims(ctx, list, lease)
}

// subjectClaims lists the subject's claims on network, uncached.
func (h *Hooks) subjectClaims(ctx context.Context, ns, machineID, iface, network string) ([]evpnv1alpha1.NetworkAddressClaim, error) {
	var list evpnv1alpha1.NetworkAddressClaimList
	if err := h.Reader.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels{evpnv1alpha1.LabelSubject: evpnv1alpha1.SubjectLabel(machineID, iface)}); err != nil {
		return nil, err
	}
	out := slices.DeleteFunc(list.Items, func(c evpnv1alpha1.NetworkAddressClaim) bool {
		return !c.Holds(machineID, iface) || c.Spec.Network != network // a hash collision of the label, or another Network
	})
	return out, nil
}

// deleteClaims deletes claims, but those of keep (nil: all), each at the
// resourceVersion it was read at.
func (h *Hooks) deleteClaims(ctx context.Context, claims []evpnv1alpha1.NetworkAddressClaim, keep *evpnv1alpha1.NetworkLease) error {
	for _, c := range claims {
		if keep != nil && c.Spec.Network == keep.Spec.Network && (c.Spec.Address == keep.Spec.IP || c.Spec.Address == keep.Spec.MAC) {
			continue
		}
		if err := h.Client.Delete(ctx, &c, client.Preconditions{UID: &c.UID, ResourceVersion: &c.ResourceVersion}); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// bindClaims marks the claims of a lease Prepare created with the lease's
// UID, a write that changes their resourceVersion: a Release on another
// replica that listed them before (it saw the previous lease go) fails to
// delete them. A claim that is gone already is claimed again; one another
// subject took meanwhile makes the lease void: it goes, and the Prepare is
// retried.
func (h *Hooks) bindClaims(ctx context.Context, n *evpnv1alpha1.Network, lease *evpnv1alpha1.NetworkLease) error {
	for kind, addr := range map[evpnv1alpha1.AddressKind]string{evpnv1alpha1.AddressIP: lease.Spec.IP, evpnv1alpha1.AddressMAC: lease.Spec.MAC} {
		c := &evpnv1alpha1.NetworkAddressClaim{}
		err := h.Reader.Get(ctx, client.ObjectKey{Namespace: n.Namespace, Name: evpnv1alpha1.ClaimName(n.Name, kind, addr)}, c)
		held := err == nil && c.Holds(lease.Spec.MachineID, lease.Spec.Interface)
		switch {
		case apierrors.IsNotFound(err):
			if held, err = h.claim(ctx, n, kind, addr, lease.Spec.MachineID, lease.Spec.Interface); err != nil {
				return err
			}
			if held {
				continue // created now: no Release listed it
			}
		case err != nil:
			return err
		}
		if !held {
			if err := h.Client.Delete(ctx, lease, client.Preconditions{UID: &lease.UID}); client.IgnoreNotFound(err) != nil {
				return err
			}
			return fmt.Errorf("address %s of interface %s was claimed by another subject meanwhile", addr, lease.Spec.Interface)
		}
		if c.Annotations[evpnv1alpha1.AnnotationLease] == string(lease.UID) {
			continue
		}
		if c.Annotations == nil {
			c.Annotations = map[string]string{}
		}
		c.Annotations[evpnv1alpha1.AnnotationLease] = string(lease.UID)
		if err := h.Client.Update(ctx, c); err != nil {
			return err
		}
	}
	return nil
}

func ownedBy(n *evpnv1alpha1.Network) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: evpnv1alpha1.GroupVersion.String(), Kind: evpnv1alpha1.KindNetwork, Name: n.Name, UID: n.UID, BlockOwnerDeletion: ptr.To(true)}}
}

// Release removes the grant from its subject's lease. The lease stays
// while its Machine wants it (Machines), without grants if this was the
// last: a recovery or an offline migration releases the old epoch's grant
// (core prunes it at once, a Fence covering it) before it prepares the new
// epoch's, which must get the same MAC and IP. Otherwise the lease goes
// with its last grant, then the subject's claims. A subject without a
// lease (a Prepare that never finished) loses its claims.
func (h *Hooks) Release(ctx context.Context, g *runtimev1alpha1.NetworkAttachment) error {
	machineID, iface, err := subject(g)
	if err != nil {
		return nil // Prepare never leased anything for it
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	network := ""
	if g.Spec.BackendRef != nil {
		network = g.Spec.BackendRef.Name
	}
	lease, err := h.leaseOf(ctx, g.Namespace, machineID, iface, network)
	if apierrors.IsNotFound(err) {
		return h.dropUnleased(ctx, g.Namespace, machineID, iface, network)
	} else if err != nil {
		return err
	}
	grants := slices.DeleteFunc(slices.Clone(lease.Spec.Grants), func(s string) bool { return s == string(g.UID) })
	if len(grants) == len(lease.Spec.Grants) {
		return nil
	}
	if len(grants) > 0 {
		lease.Spec.Grants = grants
		return h.Client.Update(ctx, lease)
	}
	wanted, err := h.wanted(ctx, lease)
	if err != nil {
		return err
	}
	if wanted {
		lease.Spec.Grants = nil
		return h.Client.Update(ctx, lease)
	}
	_, err = h.drop(ctx, lease)
	return err
}

// wanted reports whether the lease's Machine still wants it.
func (h *Hooks) wanted(ctx context.Context, lease *evpnv1alpha1.NetworkLease) (bool, error) {
	if h.Machines == nil || lease.Spec.Machine == "" {
		return false, nil
	}
	return h.Machines.Wants(ctx, lease)
}

// drop deletes the lease at the version it was read at, then the
// subject's claims the lease does not use (again: a Prepare on another
// replica). The lease goes first: claims without a lease are dropped by
// the next Release or collection; a lease without claims could be
// doubled. It reports false when the lease changed meanwhile (a Prepare
// added a grant): it stays.
func (h *Hooks) drop(ctx context.Context, lease *evpnv1alpha1.NetworkLease) (bool, error) {
	err := h.Client.Delete(ctx, lease, client.Preconditions{UID: &lease.UID, ResourceVersion: &lease.ResourceVersion})
	if apierrors.IsConflict(err) {
		return false, nil
	}
	if client.IgnoreNotFound(err) != nil {
		return false, err
	}
	return true, h.dropUnleased(ctx, lease.Namespace, lease.Spec.MachineID, lease.Spec.Interface, lease.Spec.Network)
}

// Collect drops the Network's leases without grants that their Machine no
// longer wants (gone, being deleted, another UID, or without the
// interface on this Network), read uncached, with their claims. It
// returns how many leases without grants it kept.
func (h *Hooks) Collect(ctx context.Context, n *evpnv1alpha1.Network) (int, error) {
	var leases evpnv1alpha1.NetworkLeaseList
	if err := h.Reader.List(ctx, &leases, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return 0, err
	}
	kept := 0
	for i := range leases.Items {
		lease := &leases.Items[i]
		if len(lease.Spec.Grants) > 0 {
			continue
		}
		dropped, err := h.collect(ctx, lease)
		if err != nil {
			return kept, err
		}
		if !dropped {
			kept++
		}
	}
	return kept, nil
}

// collect drops one lease without grants unless its Machine wants it.
func (h *Hooks) collect(ctx context.Context, lease *evpnv1alpha1.NetworkLease) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	wanted, err := h.wanted(ctx, lease)
	if err != nil || wanted {
		return false, err
	}
	dropped, err := h.drop(ctx, lease)
	if dropped {
		log.FromContext(ctx).Info("dropped a lease without grants: its Machine no longer wants it", "lease", lease.Name, "machine", lease.Spec.Machine, "ip", lease.Spec.IP, "mac", lease.Spec.MAC)
	}
	return dropped, err
}

// leasedOn reports whether lease is one of Network n: its name and its
// owner's UID.
func leasedOn(lease *evpnv1alpha1.NetworkLease, n *evpnv1alpha1.Network) bool {
	return lease.Spec.Network == n.Name && slices.ContainsFunc(lease.OwnerReferences, func(o metav1.OwnerReference) bool { return o.UID == n.UID })
}

// leave drops the subject's lease of an earlier Network of n's name
// (another UID; leases are per Network name), with its claims, at the
// version read: that Network is gone, and the lease is dead once no grant
// holds it. While one does, it stays, and the error is transient: Prepare
// is retried, not held.
func (h *Hooks) leave(ctx context.Context, lease *evpnv1alpha1.NetworkLease, n *evpnv1alpha1.Network) error {
	if len(lease.Spec.Grants) > 0 {
		return fmt.Errorf("interface %s is leased on network %s, held by grants %v: retried once they are released", lease.Spec.Interface, lease.Spec.Network, lease.Spec.Grants)
	}
	dropped, err := h.drop(ctx, lease)
	if err != nil {
		return err
	}
	if !dropped {
		return fmt.Errorf("the lease of interface %s on network %s changed meanwhile: retried", lease.Spec.Interface, lease.Spec.Network)
	}
	log.FromContext(ctx).Info("dropped the lease of an interface that moved to another network", "lease", lease.Name, "from", lease.Spec.Network, "to", n.Name)
	return nil
}
