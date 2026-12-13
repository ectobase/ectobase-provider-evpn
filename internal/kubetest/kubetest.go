// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package kubetest runs a kube-apiserver and etcd (controller-runtime's
// envtest, binaries from KUBEBUILDER_ASSETS, which make test sets) with the
// provider's CRDs, once per test binary.
package kubetest

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/config/crd"
)

// Scheme has the client-go and evpn.ectobase.dev types.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(evpnv1alpha1.AddToScheme(s))
	return s
}

var shared struct {
	once sync.Once
	env  *envtest.Environment
	cfg  *rest.Config
	c    client.Client
	err  error
}

// Main runs the package's tests and stops the apiserver, if one started:
// call it from TestMain, os.Exit(kubetest.Main(m)).
func Main(m *testing.M) int {
	code := m.Run()
	if shared.env != nil {
		if err := shared.env.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "kubetest: stopping envtest:", err)
		}
	}
	return code
}

// Start returns a client and config of the package's apiserver, starting it
// on first use.
func Start(t testing.TB) (client.Client, *rest.Config) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set: run the tests with make test")
	}
	shared.once.Do(func() {
		crds, err := crd.CRDs()
		if err != nil {
			shared.err = err
			return
		}
		shared.env = &envtest.Environment{CRDs: crds}
		if shared.cfg, shared.err = shared.env.Start(); shared.err != nil {
			return
		}
		shared.c, shared.err = client.New(shared.cfg, client.Options{Scheme: Scheme()})
	})
	if shared.err != nil {
		t.Fatal(shared.err)
	}
	return shared.c, shared.cfg
}

// Namespace creates a namespace with a fresh name and returns it.
func Namespace(t testing.TB, c client.Client) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "t-"}}
	if err := c.Create(context.Background(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}
