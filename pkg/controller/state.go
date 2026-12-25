// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// retryInterval is how long what waits for an API server waits between two
// attempts.
const retryInterval = 2 * time.Second

// errStateElsewhere refuses to lead a fabric whose state is in the Kubernetes cluster under
// central.
var errStateElsewhere = errors.New("controller: the state API is empty, and the Kubernetes cluster under central holds this fabric's state")

// epochIn reads the FabricEpoch in namespace through c. An API server without
// the CRD has none.
func epochIn(ctx context.Context, c client.Client, namespace string) (*evpnv1alpha1.FabricEpoch, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	e := &evpnv1alpha1.FabricEpoch{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: evpnv1alpha1.FabricEpochName}, e)
	switch {
	case err == nil:
		return e, nil
	case apierrors.IsNotFound(err), meta.IsNoMatchError(err):
		return nil, nil
	}
	return nil, err
}

// checkState lets a state API without a FabricEpoch, which no leader ever
// used, pass for a new fabric only once the Kubernetes cluster under central
// said that it has no FabricEpoch either. A state API that is empty by mistake would lose every
// fence and delegation: each subject would look like one nobody ever held.
// Its answer is needed for this once in the life of a fabric; until it
// comes, nobody serves.
func (l *leader) checkState(ctx context.Context) error {
	for {
		e, err := epochIn(ctx, l.state, l.o.Namespace)
		if err != nil {
			return fmt.Errorf("controller: reading the FabricEpoch in the state API: %w", err)
		}
		if e != nil {
			return nil
		}
		old, err := epochIn(ctx, l.central, l.o.Namespace)
		switch name := l.o.Namespace + "/" + evpnv1alpha1.FabricEpochName; {
		case err != nil:
			l.o.Log.Error("not serving yet: the state API has no FabricEpoch, and whether the Kubernetes cluster under central has the state of this fabric is not known", "fabricEpoch", name, "error", err)
		case old != nil:
			return fmt.Errorf("%w: FabricEpoch %s exists in the Kubernetes cluster under central (epoch %d) and not in the API server of --state-kubeconfig: move every FabricSubject and the FabricEpoch of namespace %s there, or, if the fabric really starts anew, delete that FabricEpoch",
				errStateElsewhere, name, old.Spec.Epoch, l.o.Namespace)
		default:
			l.o.Log.Info("neither the state API nor the Kubernetes cluster under central has a FabricEpoch: a new fabric", "fabricEpoch", name)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}

// keep runs what serves central until ctx is done: again when it ended, and only
// then, as central being away ends nothing else of the leader's part.
func (l *leader) keep(ctx context.Context, what string, run func(context.Context) error) {
	for {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		l.o.Log.Error(what+" ended; starting it again", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryInterval):
		}
	}
}

// runNetworks runs the Network controller, on central, with a manager of its own.
func (l *leader) runNetworks(ctx context.Context) error {
	mgr, err := ctrl.NewManager(l.o.Config, ctrl.Options{
		Scheme:     Scheme(),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		return err
	}
	if err := (&NetworkReconciler{Client: mgr.GetClient(), Reader: l.central, VNIs: l.o.VNIs, FabricMTU: l.o.FabricMTU,
		Hooks: l.hooks, CollectInterval: l.o.CollectInterval}).SetupWithManager(mgr); err != nil {
		return err
	}
	return mgr.Start(ctx)
}
