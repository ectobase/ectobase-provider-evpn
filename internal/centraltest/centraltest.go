// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centraltest runs central for tests: a kube-apiserver and etcd
// (envtest, KUBEBUILDER_ASSETS) with the provider's CRDs, and core's
// aggregated apiserver (ectobase-apiserver) behind them, serving every
// *.ectobase.dev group. The aggregated apiserver is built in core's own
// module directory (with core's go.mod and go.sum, so the build leaves
// this module's go.sum alone), or, when ECTOBASE_APISERVER_BINARY names
// one, that binary runs (the NixOS VM test, which has no Go toolchain).
package centraltest

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crenvtest "sigs.k8s.io/controller-runtime/pkg/envtest"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/config/crd"
	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// NetworkClass is the NetworkAttachmentClass Start creates, of plugin
// evpn.ectobase.dev, allowing live migration.
const NetworkClass = "evpn"

// EnvAPIServerBinary names a prebuilt ectobase-apiserver.
const EnvAPIServerBinary = "ECTOBASE_APISERVER_BINARY"

// apiservice holds core's APIServices (a copy of core's config/apiservice).
//
//go:embed apiservice/*.yaml
var apiservice embed.FS

// Scheme has client-go, apiregistration, core's groups and evpn's.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(apiregistrationv1.AddToScheme(s))
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	utilruntime.Must(networkingv1alpha1.AddToScheme(s))
	utilruntime.Must(storagev1alpha1.AddToScheme(s))
	utilruntime.Must(evpnv1alpha1.AddToScheme(s))
	return s
}

// Central is a running central.
type Central struct {
	Client client.Client
	Config *rest.Config
	stop   func() error
}

// Stop stops it.
func (c *Central) Stop() error { return c.stop() }

// Start boots central and waits until its API groups are served; out gets
// the aggregated apiserver's output.
func Start(out io.Writer) (_ *Central, err error) {
	crds, err := crd.CRDs()
	if err != nil {
		return nil, err
	}
	manifests, err := fs.Sub(apiservice, "apiservice")
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "ectobase-apiserver-")
	if err != nil {
		return nil, err
	}
	// kube-apiserver forwards the user's UID to central, which admits a
	// provider's facts only from its registered identity by name and UID
	// (https://ectobase.dev/operate/central/#central-requirements).
	env, err := envtest.Start(envtest.Options{
		Program:     func() (string, error) { return apiServer(dir) },
		Args:        []string{"--mode=central"},
		APIServices: manifests,
		CRDs:        crenvtest.CRDInstallOptions{CRDs: crds},
		Out:         out,
	})
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	stop := func() error { return errors.Join(env.Stop(), os.RemoveAll(dir)) }
	defer func() {
		if err != nil {
			err = errors.Join(err, stop())
		}
	}()
	c, err := client.New(env.Config, client.Options{Scheme: Scheme()})
	if err != nil {
		return nil, err
	}
	// Central's namespace, where networkproviders renew their provider
	// Leases by default.
	system := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultProviderLeaseNamespace}}
	if err := c.Create(context.Background(), system); err != nil {
		return nil, fmt.Errorf("creating namespace %s: %w", system.Name, err)
	}
	// The network class the tests' Machines and grants name: core rejects
	// a Machine interface whose class does not exist.
	class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: NetworkClass},
		Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: version.Provider, LiveMigration: true}}
	if err := c.Create(context.Background(), class); err != nil {
		return nil, fmt.Errorf("creating the %s NetworkAttachmentClass: %w", NetworkClass, err)
	}
	return &Central{Client: c, Config: env.Config, stop: stop}, nil
}

// apiServer returns the aggregated apiserver's program: the binary
// EnvAPIServerBinary names, or core's ectobase-apiserver at the version
// this module requires (a tool of go.mod), built into dir.
func apiServer(dir string) (string, error) {
	if bin := os.Getenv(EnvAPIServerBinary); bin != "" {
		return bin, nil
	}
	bin := filepath.Join(dir, "ectobase-apiserver")
	return bin, envtest.Build(bin, "github.com/ectobase/ectobase/cmd/ectobase-apiserver", "-mod=readonly")
}
