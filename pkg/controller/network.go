// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"sync"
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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// VXLANOverhead is what VXLAN over IPv4 adds to a frame: the default
// Network MTU is the fabric MTU minus this.
const VXLANOverhead = 50

// NetworkReconciler gives each Network a VNI from the range and its MTU,
// and keeps it, by finalizer, while a NetworkLease of it exists.
type NetworkReconciler struct {
	client.Client
	// Reader reads the leases uncached.
	Reader client.Reader
	// VNIs is the operator's range, inclusive.
	VNIs VNIRange
	// FabricMTU is the underlay's MTU.
	FabricMTU int32
	// ExhaustedRetry is how soon a Network that found no free VNI tries
	// again. Default 30 s.
	ExhaustedRetry time.Duration

	mu sync.Mutex
	// assumed are VNIs given to Networks whose status the cache may not
	// show yet, by Network UID.
	assumed map[types.UID]int32
}

// VNIRange is an inclusive range of VNIs.
type VNIRange struct{ First, Last int32 }

// SetupWithManager registers the reconciler: one worker, so two Networks
// never take one VNI.
func (r *NetworkReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.assumed = map[types.UID]int32{}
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
	want.Status.MTU = n.Spec.MTU
	if want.Status.MTU == 0 {
		want.Status.MTU = r.FabricMTU - VXLANOverhead
	}
	var requeue time.Duration
	if want.Status.VNI == 0 {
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
	if want.Status.VNI != 0 {
		meta.SetStatusCondition(&want.Status.Conditions, metav1.Condition{Type: evpnv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
			Reason: evpnv1alpha1.ReasonAllocated, ObservedGeneration: n.Generation, Message: fmt.Sprintf("VNI %d", want.Status.VNI)})
	}
	if !equalStatus(n.Status, want.Status) {
		if err := r.Status().Update(ctx, want); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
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

// allocate returns the lowest VNI of the range no Network has, or 0 when
// every one is taken.
func (r *NetworkReconciler) allocate(ctx context.Context, n *evpnv1alpha1.Network) (int32, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var list evpnv1alpha1.NetworkList
	if err := r.List(ctx, &list); err != nil {
		return 0, err
	}
	used := map[int32]bool{}
	live := map[types.UID]bool{}
	for _, o := range list.Items {
		live[o.UID] = true
		if o.Status.VNI != 0 {
			used[o.Status.VNI] = true
			delete(r.assumed, o.UID)
		}
	}
	for uid, v := range r.assumed {
		if !live[uid] {
			delete(r.assumed, uid)
			continue
		}
		used[v] = true
	}
	if v, ok := r.assumed[n.UID]; ok {
		return v, nil
	}
	for v := r.VNIs.First; v <= r.VNIs.Last; v++ {
		if !used[v] {
			r.assumed[n.UID] = v
			return v, nil
		}
	}
	return 0, nil
}

// finalize lets a deleted Network go once no NetworkLease of it is left,
// deleting the NetworkAddressClaims of it that are (a Prepare that never
// finished leaves claims without a lease; nothing claims on a Network
// being deleted).
func (r *NetworkReconciler) finalize(ctx context.Context, n *evpnv1alpha1.Network) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(n, evpnv1alpha1.FinalizerNetwork) {
		return ctrl.Result{}, nil
	}
	var leases evpnv1alpha1.NetworkLeaseList
	if err := r.Reader.List(ctx, &leases, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if len(leases.Items) > 0 {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	if err := r.DeleteAllOf(ctx, &evpnv1alpha1.NetworkAddressClaim{}, client.InNamespace(n.Namespace), client.MatchingLabels{evpnv1alpha1.LabelNetwork: n.Name}); err != nil {
		return ctrl.Result{}, err
	}
	patch := client.MergeFromWithOptions(n.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(n, evpnv1alpha1.FinalizerNetwork)
	if err := r.Patch(ctx, n, patch); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}
