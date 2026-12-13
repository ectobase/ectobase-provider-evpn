// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centraltest runs central for tests: a kube-apiserver and etcd
// (envtest, KUBEBUILDER_ASSETS) with the provider's CRDs, and core's
// aggregated apiserver (ectobase-apiserver) behind them, serving every
// *.ectobase.dev group. The aggregated apiserver is built from core's
// module, or, when ECTOBASE_APISERVER_BINARY names one, that binary runs
// (the NixOS VM test, which has no Go toolchain). apiserver-kit's envtest
// does the same, but only builds.
package centraltest

import (
	"embed"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/ironcore-dev/controller-utils/buildutils"
	utilsenvtest "github.com/ironcore-dev/ironcore/utils/envtest"
	utilapiserver "github.com/ironcore-dev/ironcore/utils/envtest/apiserver"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/config/crd"
)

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
func Start(out io.Writer) (*Central, error) {
	crds, err := crd.CRDs()
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "apiservice-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	entries, _ := apiservice.ReadDir("apiservice")
	for _, e := range entries {
		b, _ := apiservice.ReadFile("apiservice/" + e.Name())
		if err := os.WriteFile(filepath.Join(dir, e.Name()), b, 0o644); err != nil {
			return nil, err
		}
	}
	env := &envtest.Environment{CRDs: crds}
	ext := &utilsenvtest.EnvironmentExtensions{APIServiceDirectoryPaths: []string{dir}, ErrorIfAPIServicePathIsMissing: true}
	cfg, err := utilsenvtest.StartWithExtensions(env, ext)
	if err != nil {
		return nil, err
	}
	stopEnv := func() error { return utilsenvtest.StopWithExtensions(env, ext) }
	scheme := Scheme()
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	opts := utilapiserver.Options{
		ETCDServers: []string{env.ControlPlane.Etcd.URL.String()},
		Host:        ext.APIServiceInstallOptions.LocalServingHost,
		Port:        ext.APIServiceInstallOptions.LocalServingPort,
		CertDir:     ext.APIServiceInstallOptions.LocalServingCertDir,
		Stdout:      out, Stderr: out,
	}
	if bin := os.Getenv(EnvAPIServerBinary); bin != "" {
		opts.Command = []string{bin}
	} else {
		opts.MainPath = "github.com/ectobase/ectobase/cmd/ectobase-apiserver"
		opts.BuildOptions = []buildutils.BuildOption{buildutils.ModModeMod}
	}
	apiServer, err := utilapiserver.New(cfg, opts)
	if err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	if err := apiServer.Start(); err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	stop := func() error {
		err := apiServer.Stop()
		if e := stopEnv(); e != nil && err == nil {
			err = e
		}
		return err
	}
	if err := utilsenvtest.WaitUntilAPIServicesReadyWithTimeout(5*time.Minute, ext, cfg, c, scheme); err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stop())
	}
	return &Central{Client: c, Config: cfg, stop: stop}, nil
}
