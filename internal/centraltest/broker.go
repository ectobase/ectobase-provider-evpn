// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// PluginRef is what a grant of evpn names as its plugin: the registered
// NetworkPlugin, by name and UID (RegisterPlugin comes first).
func (c *Central) PluginRef(ctx context.Context) (*runtimev1alpha1.NetworkPluginReference, error) {
	p := &networkingv1alpha1.NetworkPlugin{}
	if err := c.Client.Get(ctx, client.ObjectKey{Name: version.Provider}, p); err != nil {
		return nil, fmt.Errorf("the registration of %s: %w", version.Provider, err)
	}
	return &runtimev1alpha1.NetworkPluginReference{Name: p.Name, UID: p.UID}, nil
}

// hostRef is core's reference to a test's host, which may be named after its
// VM or its address: core admits only lower case and no dots.
func hostRef(host string) runtimev1alpha1.HostReference {
	name := strings.ReplaceAll(strings.ToLower(host), ".", "-")
	return runtimev1alpha1.HostReference{Name: name, UID: types.UID(name + "-uid"), Generation: name + "-1"}
}

// Report returns evpn's report on host of cell (HostProviderStatus), whose computelet
// gives addresses, in the API at: central's, where the hosts' controller makes one, or the
// cell's, where its broker does. It is created if there is none. The
// controller's host reporter writes its status, in each.
func (c *Central) Report(ctx context.Context, at client.Client, cell runtimev1alpha1.CellObjectReference, host string, addresses ...string) (*runtimev1alpha1.HostProviderStatus, error) {
	ref, err := c.PluginRef(ctx)
	if err != nil {
		return nil, err
	}
	h := hostRef(host)
	r := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(cell.UID, h.UID, runtimev1alpha1.ProviderNetworkPlugin, ref.UID)},
		Spec: runtimev1alpha1.HostProviderStatusSpec{
			HostRef:     h,
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: ref.Name, UID: ref.UID},
			Addresses:   addresses,
		},
	}
	if at == c.Client {
		// The copies in a cell carry no provider label.
		r.Labels = map[string]string{runtimev1alpha1.LabelProvider: ref.Name, runtimev1alpha1.LabelCell: cell.Name}
	}
	if err := at.Create(ctx, r); apierrors.IsAlreadyExists(err) {
		return r, at.Get(ctx, client.ObjectKeyFromObject(r), r)
	} else if err != nil {
		return nil, fmt.Errorf("the report on %s: %w", host, err)
	}
	return r, nil
}

// Readiness returns the Ready condition of r, which is in the API at, as "True", or its
// status and reason ("False/ProviderUnavailable"), "" while the controller assessed nothing.
func Readiness(ctx context.Context, at client.Client, r *runtimev1alpha1.HostProviderStatus) string {
	if err := at.Get(ctx, client.ObjectKeyFromObject(r), r); err != nil {
		return err.Error()
	}
	ready := meta.FindStatusCondition(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)
	switch {
	case ready == nil:
		return ""
	case ready.Status == metav1.ConditionTrue:
		return string(ready.Status)
	}
	return string(ready.Status) + "/" + ready.Reason
}
