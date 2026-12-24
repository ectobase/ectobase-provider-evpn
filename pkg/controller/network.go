// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// VXLANOverhead is what VXLAN over IPv4 adds to a frame: the default
// Network MTU is the fabric MTU minus this.
const VXLANOverhead = 50

// NetworkReconciler gives each Network a VNI from the range, claimed by a
// NetworkVNIClaim, and its MTU, and keeps it, by finalizer, while a
// NetworkLease of it exists; then it drops its claims.
type NetworkReconciler struct {
	client.Client
	// Reader reads the leases and the VNI claims uncached.
	Reader client.Reader
	// VNIs is the operator's range, inclusive.
	VNIs VNIRange
	// FabricMTU is the underlay's MTU.
	FabricMTU int32
	// ExhaustedRetry is how soon a Network that found no free VNI tries
	// again. Default 30 s.
	ExhaustedRetry time.Duration
	// Hooks, when set, collect the Network's leases without grants whose
	// Machine no longer wants them (Hooks.Machines): on every pass, and
	// every CollectInterval (default DefaultCollectInterval) while the
	// Network has such a lease.
	Hooks           *Hooks
	CollectInterval time.Duration
}

// VNIRange is an inclusive range of VNIs.
type VNIRange struct{ First, Last int32 }

// SetupWithManager registers the reconciler, with one worker. VNIs are
// unique by their claims (NetworkVNIClaim), across workers and replicas.
func (r *NetworkReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("network").
		For(&evpnv1alpha1.Network{}).
		Watches(&evpnv1alpha1.NetworkLease{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			if n := o.GetLabels()[evpnv1alpha1.LabelNetwork]; n != "" {
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: n}}}
			}
			return nil
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}

func (r *NetworkReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	n := &evpnv1alpha1.Network{}
	if err := r.Get(ctx, req.NamespacedName, n); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !n.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, n)
	}
	if !controllerutil.ContainsFinalizer(n, evpnv1alpha1.FinalizerNetwork) {
		patch := client.MergeFromWithOptions(n.DeepCopy(), client.MergeFromWithOptimisticLock{})
		controllerutil.AddFinalizer(n, evpnv1alpha1.FinalizerNetwork)
		if err := r.Patch(ctx, n, patch); err != nil {
			return ctrl.Result{}, err
		}
	}
	want := n.DeepCopy()
	if want.Status.MTU == 0 {
		// Set once: grants' contexts carry it, so a changed --fabric-mtu
		// applies to new Networks only.
		want.Status.MTU = r.FabricMTU - VXLANOverhead
		if n.Spec.MTU != 0 && n.Spec.MTU < want.Status.MTU {
			want.Status.MTU = n.Spec.MTU
		}
	}
	if n.Spec.MTU > want.Status.MTU {
		meta.SetStatusCondition(&want.Status.Conditions, metav1.Condition{Type: evpnv1alpha1.ConditionMTUCapped, Status: metav1.ConditionTrue,
			Reason: evpnv1alpha1.ReasonFabricMTU, ObservedGeneration: n.Generation,
			Message: fmt.Sprintf("spec.mtu %d is above the fabric MTU minus %d: the interfaces get %d", n.Spec.MTU, VXLANOverhead, want.Status.MTU)})
	} else {
		meta.RemoveStatusCondition(&want.Status.Conditions, evpnv1alpha1.ConditionMTUCapped)
	}
	var requeue time.Duration
	held := true
	if want.Status.VNI != 0 {
		// Set before the claims, or the claim deleted: claim it again.
		var err error
		if held, err = r.holds(ctx, n, want.Status.VNI); err != nil {
			return ctrl.Result{}, err
		}
		if !held {
			meta.SetStatusCondition(&want.Status.Conditions, metav1.Condition{Type: evpnv1alpha1.ConditionReady, Status: metav1.ConditionFalse,
				Reason: evpnv1alpha1.ReasonVNIConflict, ObservedGeneration: n.Generation,
				Message: fmt.Sprintf("VNI %d is claimed by another Network", want.Status.VNI)})
		}
	} else {
		vni, err := r.allocate(ctx, n)
		if err != nil {
			return ctrl.Result{}, err
		}
		if vni == 0 {
			meta.SetStatusCondition(&want.Status.Conditions, metav1.Condition{Type: evpnv1alpha1.ConditionReady, Status: metav1.ConditionFalse,
				Reason: evpnv1alpha1.ReasonVNIRangeExhausted, ObservedGeneration: n.Generation,
				Message: fmt.Sprintf("every VNI of %d-%d is taken", r.VNIs.First, r.VNIs.Last)})
			requeue = r.ExhaustedRetry
			if requeue <= 0 {
				requeue = 30 * time.Second
			}
		}
		want.Status.VNI = vni
	}
	if want.Status.VNI != 0 && held {
		meta.SetStatusCondition(&want.Status.Conditions, metav1.Condition{Type: evpnv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
			Reason: evpnv1alpha1.ReasonAllocated, ObservedGeneration: n.Generation, Message: fmt.Sprintf("VNI %d", want.Status.VNI)})
	}
	if !equalStatus(n.Status, want.Status) {
		if err := r.Status().Update(ctx, want); err != nil {
			return ctrl.Result{}, err
		}
	}
	if next, err := r.collect(ctx, n); err != nil {
		return ctrl.Result{}, err
	} else if next > 0 && (requeue == 0 || next < requeue) {
		requeue = next
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

// DefaultCollectInterval is how often a Network with leases without grants
// looks at their Machines again.
const DefaultCollectInterval = time.Minute

// collect drops the Network's leases without grants that their Machine no
// longer wants (Hooks.Collect), and returns when to look again: 0 when no
// lease without grants is left.
func (r *NetworkReconciler) collect(ctx context.Context, n *evpnv1alpha1.Network) (time.Duration, error) {
	if r.Hooks == nil {
		return 0, nil
	}
	kept, err := r.Hooks.Collect(ctx, n)
	if err != nil || kept == 0 {
		return 0, err
	}
	return r.collectInterval(), nil
}

func (r *NetworkReconciler) collectInterval() time.Duration {
	if r.CollectInterval > 0 {
		return r.CollectInterval
	}
	return DefaultCollectInterval
}

func equalStatus(a, b evpnv1alpha1.NetworkStatus) bool {
	if a.VNI != b.VNI || a.MTU != b.MTU || len(a.Conditions) != len(b.Conditions) {
		return false
	}
	for i := range a.Conditions {
		x, y := a.Conditions[i], b.Conditions[i]
		if x.Type != y.Type || x.Status != y.Status || x.Reason != y.Reason || x.Message != y.Message || x.ObservedGeneration != y.ObservedGeneration {
			return false
		}
	}
	return true
}

// startVNI is where the search for the Network's VNI starts: a VNI of the
// range drawn from its UID, and so the same after a restart and for every
// replica. Were it the lowest free one, the next new Network would get the VNI
// that was freed last, and with it the bridge on a host that was cut off and
// still runs a Machine of the Network before it.
func (r *NetworkReconciler) startVNI(n *evpnv1alpha1.Network) int32 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(n.UID))
	return r.VNIs.First + int32(h.Sum64()%uint64(r.VNIs.Last-r.VNIs.First+1))
}

// allocate returns the VNI the Network holds a claim of, or claims the
// first VNI from startVNI on, round the range, that no Network claims; 0 when
// every one is claimed.
// The claims (uncached) make the VNIs unique however many controller
// replicas allocate at once: a claim another Network holds is skipped for
// the next VNI. When none is free, the claims whose Network is gone are
// deleted (reap), and it tries once more.
func (r *NetworkReconciler) allocate(ctx context.Context, n *evpnv1alpha1.Network) (int32, error) {
	for attempt := 0; ; attempt++ {
		var claims evpnv1alpha1.NetworkVNIClaimList
		if err := r.Reader.List(ctx, &claims); err != nil {
			return 0, err
		}
		taken := map[int32]bool{}
		for _, c := range claims.Items {
			if c.Holds(n) {
				return c.Spec.VNI, nil
			}
			taken[c.Spec.VNI] = true
		}
		v := r.startVNI(n)
		for range r.VNIs.Last - r.VNIs.First + 1 {
			if !taken[v] {
				if held, err := r.claim(ctx, n, v); err != nil || held {
					return v, err
				}
			}
			if v++; v > r.VNIs.Last {
				v = r.VNIs.First
			}
		}
		if attempt > 0 {
			return 0, nil
		}
		reaped, err := r.reap(ctx, claims.Items)
		if err != nil || reaped == 0 {
			return 0, err
		}
	}
}

// reap deletes the claims of the range whose Network is gone, or is
// another incarnation of its name (another UID), read uncached: a leak of
// a Network whose finalizer never ran. It returns how many it deleted.
// The delete is conditional on the claim's UID and version, so a claim
// made again meanwhile stays.
func (r *NetworkReconciler) reap(ctx context.Context, claims []evpnv1alpha1.NetworkVNIClaim) (int, error) {
	n := 0
	for _, c := range claims {
		if c.Spec.VNI < r.VNIs.First || c.Spec.VNI > r.VNIs.Last {
			continue
		}
		owner := &evpnv1alpha1.Network{}
		err := r.Reader.Get(ctx, client.ObjectKey{Namespace: c.Spec.Network.Namespace, Name: c.Spec.Network.Name}, owner)
		if err == nil && string(owner.UID) == c.Spec.Network.UID {
			continue
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return n, err
		}
		if err := r.Delete(ctx, &c, client.Preconditions{UID: &c.UID, ResourceVersion: &c.ResourceVersion}); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				continue
			}
			return n, err
		}
		log.FromContext(ctx).Info("deleted a leaked VNI claim: its Network is gone", "vni", c.Spec.VNI, "network", c.Spec.Network)
		n++
	}
	return n, nil
}

// holds reports whether n holds the claim of vni, claiming it if no one
// does.
func (r *NetworkReconciler) holds(ctx context.Context, n *evpnv1alpha1.Network, vni int32) (bool, error) {
	c := &evpnv1alpha1.NetworkVNIClaim{}
	err := r.Reader.Get(ctx, client.ObjectKey{Name: evpnv1alpha1.VNIClaimName(vni)}, c)
	if apierrors.IsNotFound(err) {
		return r.claim(ctx, n, vni)
	}
	return err == nil && c.Holds(n), err
}

// claim creates the claim of vni for n, and reports whether n holds it:
// false when another Network does.
func (r *NetworkReconciler) claim(ctx context.Context, n *evpnv1alpha1.Network, vni int32) (bool, error) {
	c := &evpnv1alpha1.NetworkVNIClaim{
		ObjectMeta: metav1.ObjectMeta{Name: evpnv1alpha1.VNIClaimName(vni), Labels: map[string]string{evpnv1alpha1.LabelNetwork: n.Name}},
		Spec: evpnv1alpha1.NetworkVNIClaimSpec{VNI: vni, Network: evpnv1alpha1.NetworkReference{
			Namespace: n.Namespace, Name: n.Name, UID: string(n.UID),
		}},
	}
	err := r.Create(ctx, c)
	if !apierrors.IsAlreadyExists(err) {
		return err == nil, err
	}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(c), c); err != nil {
		return false, client.IgnoreNotFound(err) // gone again: the next VNI
	}
	return c.Holds(n), nil
}

// finalize lets a deleted Network go once no NetworkLease of it is left,
// deleting its NetworkVNIClaim and the NetworkAddressClaims of it that are
// left (a Prepare that never finished leaves claims without a lease;
// nothing claims on a Network being deleted). It first drops the leases
// without grants whose Machine no longer wants them: a lease a Machine
// still wants keeps the Network, so a Machine on a Network being deleted
// can still be recovered or migrated (Prepare takes a new grant of a
// subject leased already); the Network goes once its last Machine went or
// dropped the interface.
func (r *NetworkReconciler) finalize(ctx context.Context, n *evpnv1alpha1.Network) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(n, evpnv1alpha1.FinalizerNetwork) {
		return ctrl.Result{}, nil
	}
	if _, err := r.collect(ctx, n); err != nil {
		return ctrl.Result{}, err
	}
	var leases evpnv1alpha1.NetworkLeaseList
	if err := r.Reader.List(ctx, &leases, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if len(leases.Items) > 0 {
		return ctrl.Result{RequeueAfter: min(10*time.Second, r.collectInterval())}, nil
	}
	if err := r.DeleteAllOf(ctx, &evpnv1alpha1.NetworkAddressClaim{}, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return ctrl.Result{}, err
	}
	var vnis evpnv1alpha1.NetworkVNIClaimList
	if err := r.Reader.List(ctx, &vnis, client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return ctrl.Result{}, err
	}
	for _, c := range vnis.Items {
		if !c.Holds(n) {
			continue
		}
		if err := r.Delete(ctx, &c, client.Preconditions{UID: &c.UID}); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	patch := client.MergeFromWithOptions(n.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(n, evpnv1alpha1.FinalizerNetwork)
	if err := r.Patch(ctx, n, patch); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}
