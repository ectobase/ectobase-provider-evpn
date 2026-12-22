// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
)

// EnvCoreChart names core's central chart, rendered, where there is no Go
// toolchain to find core's module (the NixOS VM test).
const EnvCoreChart = "ECTOBASE_CORE_CHART"

// Apply creates the objects of the YAML documents in manifest that keep
// takes (nil: all); one that exists stays as it is.
func (c *Central) Apply(ctx context.Context, manifest []byte, keep func(*unstructured.Unstructured) bool) error {
	d := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(manifest), 4096)
	for {
		u := &unstructured.Unstructured{}
		if err := d.Decode(&u.Object); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		if len(u.Object) == 0 || keep != nil && !keep(u) {
			continue
		}
		if err := c.Client.Create(ctx, u); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating %s %s: %w", u.GetKind(), u.GetName(), err)
		}
	}
}

// ApplyCoreProviders installs what core's central chart has for providers:
// their namespace and ClusterRoles, and the admission of provider Leases.
func (c *Central) ApplyCoreProviders(ctx context.Context) error {
	path := os.Getenv(EnvCoreChart)
	if path == "" {
		dir, err := exec.CommandContext(ctx, "go", "list", "-m", "-f", "{{.Dir}}", "github.com/ectobase/ectobase").Output()
		if err != nil {
			return fmt.Errorf("finding core's module: %w", err)
		}
		path = filepath.Join(strings.TrimSpace(string(dir)), "deploy/helm/testdata/ectobase-central.golden.yaml")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return c.Apply(ctx, b, func(u *unstructured.Unstructured) bool {
		return u.GetLabels()["app.kubernetes.io/component"] == "providers"
	})
}

// InstallProvider installs the controller's permissions as an operator
// does: core's part (ApplyCoreProviders), and the manifest at rbac
// (deploy/rbac) with namespace in place of its --namespace. It registers the
// manifest's ServiceAccount as the provider, and returns it.
func (c *Central) InstallProvider(ctx context.Context, rbac, namespace string) (*corev1.ServiceAccount, error) {
	if err := c.ApplyCoreProviders(ctx); err != nil {
		return nil, fmt.Errorf("core's part: %w", err)
	}
	b, err := os.ReadFile(rbac)
	if err != nil {
		return nil, err
	}
	var name string
	b = bytes.ReplaceAll(b, []byte(controller.DefaultNamespace), []byte(namespace))
	if err := c.Apply(ctx, b, func(u *unstructured.Unstructured) bool {
		if u.GetKind() == "ServiceAccount" && u.GetNamespace() == runtimev1alpha1.ProviderNamespace {
			name = u.GetName()
		}
		return true
	}); err != nil {
		return nil, err
	}
	if name == "" {
		return nil, fmt.Errorf("%s has no ServiceAccount in %s", rbac, runtimev1alpha1.ProviderNamespace)
	}
	return c.RegisterPlugin(ctx, name)
}

// RegisterPlugin registers the ServiceAccount ectobase-providers/<name>
// (created, with the namespace, if missing) as the provider identity of the
// NetworkPlugin evpn.ectobase.dev, and returns it: central admits the
// plugin's facts (its Fence entries, its status, its reports) only from that
// identity, by name and UID.
func (c *Central) RegisterPlugin(ctx context.Context, name string) (*corev1.ServiceAccount, error) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.ProviderNamespace}}
	if err := c.Client.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		return nil, err
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: name}}
	if err := c.Client.Create(ctx, sa); apierrors.IsAlreadyExists(err) {
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(sa), sa); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	return sa, controller.RegisterPlugin(ctx, c.Client, name)
}
