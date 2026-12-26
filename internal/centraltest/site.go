// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"

	"github.com/ectobase/ectobase-provider-evpn/config/crd"
	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// Site is a cell: its ComputeCell in central, and an API server that has nothing to do
// with central and stands for its API. The runtime kinds in it are CRDs that take
// anything, so what a cell's own API would refuse is accepted here, as from a cell that
// is not to be trusted. It can be the provider's state API as well.
//
// The methods play the cell's part and central's with a Machine that is delegated to it
// (delegated.go).
type Site struct {
	client.Client // the cell's administrator
	Config        *rest.Config
	Cell          runtimev1alpha1.CellObjectReference
	// Link is the way there that the provider is told (Publish, Known).
	Link *Link
	// Provider is a directory with the provider's tls.crt and tls.key for the cell, of
	// the CA ProviderCA.
	Provider   string
	ProviderCA []byte

	central *Central
	ranges  []string
	env     *envtest.Environment
}

// StartSite registers a cell in central whose hosts have addresses in hostRanges, and
// boots its API. Central does not say where that is before Publish.
func (c *Central) StartSite(ctx context.Context, hostRanges ...string) (_ *Site, err error) {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: hostRanges}}
	if err := c.Client.Create(ctx, cc); err != nil {
		return nil, fmt.Errorf("the ComputeCell: %w", err)
	}
	crds, err := crd.CRDs()
	if err != nil {
		return nil, err
	}
	crds = append(crds,
		anyRuntimeKind("MachineInstance", "machineinstances", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("NetworkAttachment", "networkattachments", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("Fence", "fences", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("Host", "hosts", apiextensionsv1.ClusterScoped),
		anyRuntimeKind("HostProviderStatus", "hostproviderstatuses", apiextensionsv1.ClusterScoped),
		anyRuntimeKind("CellIdentity", "cellidentities", apiextensionsv1.ClusterScoped))
	s := &Site{Cell: runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}, central: c, ranges: hostRanges, env: &envtest.Environment{CRDs: crds}}
	if s.Config, err = s.env.Start(); err != nil {
		return nil, fmt.Errorf("the API server of %s: %w", cc.Name, err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Stop())
		}
	}()
	if s.Client, err = client.New(s.Config, client.Options{Scheme: Scheme()}); err != nil {
		return nil, err
	}
	if s.Link, err = newLink(s.Config); err != nil {
		return nil, err
	}
	if err := s.issueProvider(); err != nil {
		return nil, fmt.Errorf("the provider's certificate: %w", err)
	}
	for _, o := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultElectionNamespace}},
		// What a provider asks a cell's API first: whose it is.
		&runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName}, Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: s.Cell}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: cellProviders},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
			Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.GroupKind, Name: cellProviders}}},
	} {
		if err := s.Create(ctx, o); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// cellProviders is the group of the providers in a cell.
const cellProviders = "ectobase:cell-providers"

func (s *Site) issueProvider() error {
	user, err := s.env.AddUser(envtest.User{Name: "system:provider:" + version.Provider, Groups: []string{cellProviders}}, nil)
	if err != nil {
		return err
	}
	if s.Provider, err = os.MkdirTemp("", "cell-provider-"); err != nil {
		return err
	}
	for name, b := range map[string][]byte{"tls.crt": user.Config().CertData, "tls.key": user.Config().KeyData} {
		if err := os.WriteFile(filepath.Join(s.Provider, name), b, 0o600); err != nil {
			return err
		}
	}
	s.ProviderCA, err = os.ReadFile(filepath.Join(s.env.ControlPlane.GetAPIServer().CertDir, "client-cert-auth-ca.crt"))
	return err
}

// Stop stops the cell's API. Its ComputeCell stays.
func (s *Site) Stop() error {
	if s.Link != nil {
		s.Link.close()
	}
	if s.Provider != "" {
		_ = os.RemoveAll(s.Provider)
	}
	return s.env.Stop()
}

// Publish has central say where the cell's API is, as the cell's broker reports it.
func (s *Site) Publish(ctx context.Context) error {
	cc := &computev1alpha1.ComputeCell{}
	if err := s.central.Client.Get(ctx, client.ObjectKey{Name: s.Cell.Name}, cc); err != nil {
		return err
	}
	k := s.Known()
	cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: k.Server, CABundle: k.CABundle}
	return s.central.Client.Status().Update(ctx, cc)
}

// Known is the cell as a provider keeps it that central told of it.
func (s *Site) Known() providercell.Cell {
	k := providercell.Cell{Name: s.Cell.Name, UID: s.Cell.UID, Server: s.Link.Config(s.Config).Host, CABundle: s.Config.CAData}
	for _, r := range s.ranges {
		k.HostRanges = append(k.HostRanges, netip.MustParsePrefix(r))
	}
	return k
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
	k, err := newLink(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.close)
	return k
}

func newLink(cfg *rest.Config) (*Link, error) {
	target := cfg.Host
	if u, err := url.Parse(cfg.Host); err == nil && u.Host != "" {
		target = u.Host
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	k := &Link{listener: l, target: target, conns: map[net.Conn]bool{}}
	go k.serve()
	return k, nil
}

func (k *Link) close() {
	k.Cut(true)
	_ = k.listener.Close()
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
