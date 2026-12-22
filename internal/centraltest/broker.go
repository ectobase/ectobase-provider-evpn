// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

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

// HostUID is the UID of the host named host.
func HostUID(host string) types.UID { return types.UID(host + "-uid") }

// Report returns evpn's report on host (HostProviderStatus), whose
// computelet gives addresses, creating it as the cell's broker does if there
// is none. The controller's host reporter writes its status.
func (c *Central) Report(ctx context.Context, host string, addresses ...string) (*runtimev1alpha1.HostProviderStatus, error) {
	ref, err := c.PluginRef(ctx)
	if err != nil {
		return nil, err
	}
	r := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{
			Name:   runtimev1alpha1.HostProviderStatusName(HostUID(host), runtimev1alpha1.ProviderNetworkPlugin, ref.UID),
			Labels: map[string]string{runtimev1alpha1.LabelProvider: ref.Name, runtimev1alpha1.LabelCell: CellA().Name},
		},
		Spec: runtimev1alpha1.HostProviderStatusSpec{
			HostRef:     runtimev1alpha1.HostReference{Name: host, UID: HostUID(host)},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: ref.Name, UID: ref.UID},
			Addresses:   addresses,
		},
	}
	if err := c.Client.Create(ctx, r); apierrors.IsAlreadyExists(err) {
		return r, c.Client.Get(ctx, client.ObjectKeyFromObject(r), r)
	} else if err != nil {
		return nil, fmt.Errorf("the report on %s: %w", host, err)
	}
	return r, nil
}

// Bind reports, as the cell's broker does, that na was committed to host
// and plumbed there with binding.
func (c *Central) Bind(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, host string, binding []byte) error {
	obj := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(runtimeac.NetworkAttachmentStatus().
		WithBinding(runtimeac.NetworkBinding().WithData(binding...).WithEpoch(na.Spec.Epoch)).
		WithHostBinding(runtimeac.HostBinding().WithRevision(1).WithInstanceUID(na.Spec.InstanceUID).WithMachineEpoch(na.Spec.Epoch).
			WithHostRef(runtimeac.HostReference().WithName(host).WithUID(HostUID(host)))))
	return c.Client.Status().Apply(ctx, obj, client.FieldOwner("ectobase-broker"), client.ForceOwnership)
}
