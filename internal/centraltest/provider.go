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
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestIdentity is the provider identity ProviderConfig registers: a
// ServiceAccount of central's providers' namespace with every right.
const TestIdentity = "evpn-tests"

// ProviderConfig registers TestIdentity (RegisterPlugin), binds it to
// cluster-admin, and returns a config that acts as it: the controller's
// config in the tests that do not check its RBAC.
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
	return c.As(ctx, runtimev1alpha1.ProviderNamespace, TestIdentity)
}

// As returns a config that acts as the ServiceAccount namespace/name, by a
// TokenRequest token.
func (c *Central) As(ctx context.Context, namespace, name string) (*rest.Config, error) {
	tr := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](4 * 3600)}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
	if err := c.Client.SubResource("token").Create(ctx, sa, tr); err != nil {
		return nil, fmt.Errorf("a token of %s: %w", name, err)
	}
	cfg := rest.AnonymousClientConfig(c.Config)
	cfg.BearerToken = tr.Status.Token
	return cfg, nil
}
