// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// NextLeaderToken draws the token of a leader that just took over: it
// raises namespace's FabricEpoch by one, at the version it read, and
// returns the new value. The epoch is raised past the highest token any
// FabricSubject carries as well, so a FabricEpoch that was deleted (it is
// created again) or restored from an older backup never hands out a token
// the FabricSubjects refuse. Two callers never get the same token. cells tells
// which cells the leader serves (FabricEpochSpec.Cells).
func NextLeaderToken(ctx context.Context, c client.Client, namespace, cells string) (int64, error) {
	key := client.ObjectKey{Namespace: namespace, Name: evpnv1alpha1.FabricEpochName}
	for attempt := 0; attempt < 10; attempt++ {
		var subjects evpnv1alpha1.FabricSubjectList
		if err := c.List(ctx, &subjects, client.InNamespace(namespace)); err != nil {
			return 0, fmt.Errorf("listing the FabricSubjects: %w", err)
		}
		var highest int64
		for _, s := range subjects.Items {
			highest = max(highest, s.Spec.LeaderToken)
		}
		e := &evpnv1alpha1.FabricEpoch{}
		err := c.Get(ctx, key, e)
		switch {
		case apierrors.IsNotFound(err):
			e = &evpnv1alpha1.FabricEpoch{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: key.Name}, Spec: evpnv1alpha1.FabricEpochSpec{Epoch: highest + 1, Cells: cells}}
			err = c.Create(ctx, e)
		case err != nil:
			return 0, fmt.Errorf("reading the FabricEpoch: %w", err)
		default:
			e.Spec.Epoch, e.Spec.Cells = max(e.Spec.Epoch, highest)+1, cells
			err = c.Update(ctx, e)
		}
		if err == nil {
			return e.Spec.Epoch, nil
		}
		if !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err) {
			return 0, fmt.Errorf("raising the FabricEpoch: %w", err)
		}
	}
	return 0, fmt.Errorf("raising the FabricEpoch: it kept changing")
}
