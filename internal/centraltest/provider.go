// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"fmt"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// TestIdentity is the provider identity ProviderConfig registers: a
// ServiceAccount of central's providers' namespace with every right.
const TestIdentity = "evpn-tests"

// RegisterPlugin registers the ServiceAccount ectobase-providers/<name>
// (created, with the namespace, if missing) as the provider identity of
// the NetworkPlugin evpn.ectobase.dev (created, or its identityRef
// replaced), as an operator does before the controller starts: central
// admits the plugin's facts (its Fence entries, its status, its reports)
// only from that identity, by name and UID. It returns the
// ServiceAccount's UID.
func (c *Central) RegisterPlugin(ctx context.Context, name string) (types.UID, error) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.ProviderNamespace}}
	if err := c.Client.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: name}}
	if err := c.Client.Create(ctx, sa); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	if err := c.Client.Get(ctx, client.ObjectKeyFromObject(sa), sa); err != nil {
		return "", err
	}
	ref := networkingv1alpha1.ProviderIdentityReference{Name: name, UID: sa.UID}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		p := &networkingv1alpha1.NetworkPlugin{}
		err := c.Client.Get(ctx, client.ObjectKey{Name: version.Provider}, p)
		if apierrors.IsNotFound(err) {
			p = &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: version.Provider}}
			p.Spec.IdentityRef = ref
			return c.Client.Create(ctx, p)
		}
		if err != nil {
			return err
		}
		p.Spec.IdentityRef = ref
		return c.Client.Update(ctx, p)
	})
	if err != nil {
		return "", fmt.Errorf("registering %s on the NetworkPlugin %s: %w", name, version.Provider, err)
	}
	return sa.UID, nil
}

// ProviderConfig registers TestIdentity (RegisterPlugin), binds it to
// cluster-admin, and returns a config that acts as it (a TokenRequest
// token): the controller's config in the tests that do not check its RBAC.
func (c *Central) ProviderConfig(ctx context.Context) (*rest.Config, error) {
	if _, err := c.RegisterPlugin(ctx, TestIdentity); err != nil {
		return nil, err
	}
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: TestIdentity},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: runtimev1alpha1.ProviderNamespace, Name: TestIdentity}},
	}
	if err := c.Client.Create(ctx, crb); err != nil && !apierrors.IsAlreadyExists(err) {
		return nil, err
	}
	tr := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](4 * 3600)}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: TestIdentity}}
	if err := c.Client.SubResource("token").Create(ctx, sa, tr); err != nil {
		return nil, fmt.Errorf("a token of %s: %w", TestIdentity, err)
	}
	cfg := rest.AnonymousClientConfig(c.Config)
	cfg.BearerToken = tr.Status.Token
	return cfg, nil
}
