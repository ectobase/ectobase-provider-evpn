// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/config/crd"
)

// StartSite boots an API server that has nothing to do with central: the
// provider's state API and a cell's in one. The runtime kinds in it are CRDs
// that take anything, so what a cell's own API would refuse is accepted here,
// as from a cell that is not to be trusted. It stops with the test.
func StartSite(t testing.TB, cell runtimev1alpha1.CellObjectReference) (client.Client, *rest.Config) {
	t.Helper()
	crds, err := crd.CRDs()
	if err != nil {
		t.Fatal(err)
	}
	crds = append(crds,
		anyRuntimeKind("MachineInstance", "machineinstances", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("NetworkAttachment", "networkattachments", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("Fence", "fences", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("Host", "hosts", apiextensionsv1.ClusterScoped),
		anyRuntimeKind("HostProviderStatus", "hostproviderstatuses", apiextensionsv1.ClusterScoped),
		anyRuntimeKind("CellIdentity", "cellidentities", apiextensionsv1.ClusterScoped))
	env := &envtest.Environment{CRDs: crds}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stopping the site's API server: %v", err)
		}
	})
	c, err := client.New(cfg, client.Options{Scheme: Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultElectionNamespace}}
	if err := c.Create(context.Background(), ns); err != nil {
		t.Fatal(err)
	}
	// What a provider asks a cell's API first: whose it is.
	id := &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: cell}}
	if err := c.Create(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	return c, cfg
}

func anyRuntimeKind(kind, plural string, scope apiextensionsv1.ResourceScope) *apiextensionsv1.CustomResourceDefinition {
	gv := runtimev1alpha1.SchemeGroupVersion
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: plural + "." + gv.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{Group: gv.Group, Scope: scope,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: kind, ListKind: kind + "List", Plural: plural, Singular: strings.ToLower(kind)},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: gv.Version, Served: true, Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{Status: &apiextensionsv1.CustomResourceSubresourceStatus{}},
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
					Type: "object", XPreserveUnknownFields: ptr.To(true)}}}}}}
}

// Link is the way to an API server that a test can cut.
type Link struct {
	listener net.Listener
	target   string

	mu    sync.Mutex
	cut   bool
	conns map[net.Conn]bool
}

// NewLink returns an open link to cfg's API server, until the test ends.
func NewLink(t testing.TB, cfg *rest.Config) *Link {
	t.Helper()
	target := cfg.Host
	if u, err := url.Parse(cfg.Host); err == nil && u.Host != "" {
		target = u.Host
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	k := &Link{listener: l, target: target, conns: map[net.Conn]bool{}}
	go k.serve()
	t.Cleanup(func() {
		k.Cut(true)
		_ = l.Close()
	})
	return k
}

// Config is cfg over the link.
func (k *Link) Config(cfg *rest.Config) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.Host = fmt.Sprintf("https://%s", k.listener.Addr())
	return c
}

// Cut closes every connection and refuses new ones, or lets them through
// again.
func (k *Link) Cut(cut bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.cut = cut
	if cut {
		for c := range k.conns {
			_ = c.Close()
		}
		clear(k.conns)
	}
}

func (k *Link) serve() {
	for {
		in, err := k.listener.Accept()
		if err != nil {
			return
		}
		go k.forward(in)
	}
}

func (k *Link) forward(in net.Conn) {
	defer func() { _ = in.Close() }()
	out, err := net.Dial("tcp", k.target)
	if err != nil {
		return
	}
	defer func() { _ = out.Close() }()
	k.mu.Lock()
	if k.cut {
		k.mu.Unlock()
		return
	}
	k.conns[in] = true
	k.mu.Unlock()
	go func() {
		defer func() { _, _ = in.Close(), out.Close() }()
		_, _ = io.Copy(out, in)
	}()
	_, _ = io.Copy(in, out)
}
