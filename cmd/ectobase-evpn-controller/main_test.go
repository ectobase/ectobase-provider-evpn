// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
	"github.com/ectobase/ectobase-provider-evpn/internal/shorttmp"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// forCells are the flags with which the controller finds and reaches the cells.
var forCells = []string{"--cell-certificate-dir=/certs", "--known-cells=/known", "--known-cells-configmap=ns/known"}

func TestFlags(t *testing.T) {
	c, err := parseFlags(append([]string{"--router-id=10.255.0.2", "--bgp-local-address=10.0.0.21", "--rr=10.0.0.1", "--vni-range=100-199", "--leader-elect=false", "--fabric=f1"}, forCells...))
	if err != nil {
		t.Fatal(err)
	}
	o := c.options
	if o.VNIs != (controller.VNIRange{First: 100, Last: 199}) || !o.DisableLeaderElection || o.Fabric != "f1" || o.FabricMTU != 1500 ||
		o.Speaker.RouterID != "10.255.0.2" || o.Speaker.LocalAddress != "10.0.0.21" || len(o.Speaker.RRs) != 1 || o.Namespace != controller.DefaultNamespace || o.Speaker.ASN != 65000 ||
		o.ProviderLeaseNamespace != "ectobase-system" {
		t.Fatalf("options %+v", o)
	}
	// The controller's short timers by default; no auth unless asked.
	if o.Speaker.GracefulRestartTime != controller.DefaultGracefulRestartTime || o.Speaker.HoldTime != controller.DefaultHoldTime ||
		o.Speaker.KeepaliveInterval != controller.DefaultKeepalive || o.Speaker.Password != "" || o.Speaker.TTLSecurityHops != 0 {
		t.Fatalf("speaker %+v", o.Speaker)
	}
	// controller.Run sets Restarting and OriginateOnly itself; the binary
	// never makes the backend's speaker receive-only.
	if o.Speaker.ReceiveOnly {
		t.Fatalf("speaker %+v: receive-only", o.Speaker)
	}
	if o.CollectInterval != controller.DefaultCollectInterval {
		t.Fatalf("collect interval %v, want the default", o.CollectInterval)
	}
	fabric := []string{"--router-id=10.255.0.2", "--bgp-local-address=10.0.0.21", "--rr=10.0.0.1"}
	ok := slices.Concat(fabric, forCells)
	with := func(extra ...string) []string { return append(slices.Clone(ok), extra...) }
	if c, err := parseFlags(with("--collect-interval=10s")); err != nil || c.options.CollectInterval != 10*time.Second {
		t.Fatalf("--collect-interval: %+v, %v", c, err)
	}
	if c, err := parseFlags(with("--provider-lease-namespace=central-system")); err != nil || c.options.ProviderLeaseNamespace != "central-system" {
		t.Fatalf("--provider-lease-namespace: %+v, %v", c, err)
	}
	if c, err := parseFlags(with("--asn=4200000001")); err != nil || c.options.Speaker.ASN != 4200000001 {
		t.Fatalf("a four-octet AS: %+v, %v", c, err)
	}
	if c, err := parseFlags(with("--bgp-graceful-restart-time=60", "--bgp-hold-time=30", "--bgp-keepalive=10")); err != nil ||
		c.options.Speaker.GracefulRestartTime != 60 || c.options.Speaker.HoldTime != 30 || c.options.Speaker.KeepaliveInterval != 10 {
		t.Fatalf("timers: %+v, %v", c, err)
	}
	// The state is in the Kubernetes cluster under central, unless told otherwise.
	if c, err := parseFlags(ok); err != nil || c.stateKubeconfig != "" ||
		c.options.Cells.CertificateDir != "/certs" || c.options.Cells.KnownCells != "/known" || c.options.Cells.ConfigMap.Name != "known" {
		t.Fatalf("the cells: %+v, %v", c, err)
	}
	if c, err := parseFlags(with("--state-kubeconfig=/state")); err != nil || c.stateKubeconfig != "/state" {
		t.Fatalf("--state-kubeconfig: %+v, %v", c, err)
	}
	for i, missing := range forCells {
		name, _, _ := strings.Cut(missing, "=")
		if _, err := parseFlags(slices.Concat(fabric, forCells[:i], forCells[i+1:])); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: %v", name, err)
		}
	}
	pw := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pw, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c, err := parseFlags(with("--bgp-password-file="+pw, "--ttl-security-hops=2")); err != nil ||
		c.options.Speaker.Password != "s3cret" || c.options.Speaker.TTLSecurityHops != 2 {
		t.Fatalf("auth: %+v, %v", c, err)
	}
	for _, bad := range [][]string{
		append([]string{"--bgp-local-address=10.0.0.21", "--rr=10.0.0.1"}, forCells...),
		append([]string{"--router-id=10.255.0.2", "--bgp-local-address=10.0.0.21"}, forCells...),
		append([]string{"--router-id=10.255.0.2", "--rr=10.0.0.1"}, forCells...),
		with("--vni-range=0-10"),
		with("--vni-range=10-70000"),
		with("--vni-range=20-10"),
		with("--asn=0"),
		with("--asn=4294967296"),
		with("--bgp-graceful-restart-time=0"),
		with("--bgp-graceful-restart-time=4096"),
		with("--bgp-hold-time=2"),
		with("--bgp-hold-time=9", "--bgp-keepalive=4"),
		with("--bgp-keepalive=0"),
		with("--bgp-password-file=/nonexistent"),
		with("--ttl-security-hops=255"),
		with("--provider-lease-namespace="),
		with("--graceful-restart-time=30"), // renamed --bgp-graceful-restart-time
		{"--what"},
	} {
		if _, err := parseFlags(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

// TestRunNeedsTheCertificate: a controller without its certificate for the cells ends at
// its start and says which file it has no use without.
func TestRunNeedsTheCertificate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	must(t, clientcmd.WriteToFile(clientcmdapi.Config{Clusters: map[string]*clientcmdapi.Cluster{"a": {Server: "https://127.0.0.1:1"}},
		Contexts: map[string]*clientcmdapi.Context{"a": {Cluster: "a"}}, CurrentContext: "a"}, path))
	certs := t.TempDir()
	c, err := parseFlags([]string{"--router-id=10.255.0.2", "--bgp-local-address=10.0.0.21", "--rr=10.0.0.1", "--kubeconfig=" + path,
		"--cell-certificate-dir=" + certs, "--known-cells=" + certs, "--known-cells-configmap=ns/known"})
	must(t, err)
	if err := run(t.Context(), c, slog.New(slog.DiscardHandler)); err == nil || !strings.Contains(err.Error(), "--cell-certificate-dir") || !strings.Contains(err.Error(), filepath.Join(certs, "tls.crt")) {
		t.Fatalf("run without a certificate: %v", err)
	}
}

var central struct {
	once sync.Once
	c    *centraltest.Central
	out  bytes.Buffer
	err  error
}

// TestMain stops central if a test started it.
func TestMain(m *testing.M) {
	code := m.Run()
	if central.c != nil {
		if err := central.c.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "stopping central:", err)
		}
	}
	os.Exit(code)
}

func startCentral(t *testing.T) *centraltest.Central {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set: run the tests with make test")
	}
	central.once.Do(func() { central.c, central.err = centraltest.Start(io.Discard) })
	if central.err != nil {
		t.Fatal(central.err)
	}
	return central.c
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); !cond(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// kubeconfig writes a kubeconfig of central that acts as user with uid.
func kubeconfig(t *testing.T, cen *centraltest.Central, user string, uid types.UID) string {
	t.Helper()
	cfg := cen.Config
	return kubeconfigOf(t, cfg, clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken, Impersonate: user, ImpersonateUID: string(uid)})
}

// kubeconfigOf writes a kubeconfig of cfg's cluster that authenticates as
// auth.
func kubeconfigOf(t *testing.T, cfg *rest.Config, auth clientcmdapi.AuthInfo) string {
	t.Helper()
	kc := clientcmdapi.NewConfig()
	kc.Clusters["central"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	kc.AuthInfos["controller"] = &auth
	kc.Contexts["central"] = &clientcmdapi.Context{Cluster: "central", AuthInfo: "controller"}
	kc.CurrentContext = "central"
	p := filepath.Join(t.TempDir(), "kubeconfig")
	must(t, clientcmd.WriteToFile(*kc, p))
	return p
}

// TestRegisterKeepsThePlugin runs --register as the chart's Job does, with
// the permissions the chart gives it: at the install it creates the
// NetworkPlugin; at an upgrade, and when the controller's ServiceAccount was
// made anew, the NetworkPlugin keeps its UID, which every grant names, and
// names the ServiceAccount there is.
func TestRegisterKeepsThePlugin(t *testing.T) {
	cen := startCentral(t)
	c, ctx := cen.Client, context.Background()
	must(t, cen.ApplyCoreProviders(ctx))
	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: charttest.Namespace}}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	const registrar, identity = charttest.Release + "-register", charttest.Release + "-controller"
	for _, o := range charttest.Render(t, charttest.Chart, charttest.Required...) {
		if k := o.GetKind(); o.GetName() == registrar && k != "Job" || o.GetName() == identity && k == "ServiceAccount" {
			must(t, c.Create(ctx, o))
		}
	}
	cfg, err := cen.As(ctx, charttest.Namespace, registrar)
	must(t, err)
	kc := kubeconfigOf(t, cfg, clientcmdapi.AuthInfo{Token: cfg.BearerToken})

	if err := c.Delete(ctx, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: controller.DefaultPlugin}}); client.IgnoreNotFound(err) != nil {
		t.Fatal(err) // another test's
	}
	var first types.UID
	for _, when := range []string{"install", "upgrade", "reinstall"} {
		sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: identity}}
		if when == "reinstall" {
			must(t, c.Delete(ctx, sa))
			sa.ResourceVersion, sa.UID = "", ""
			must(t, c.Create(ctx, sa))
		}
		must(t, c.Get(ctx, client.ObjectKeyFromObject(sa), sa))
		if code := runMain([]string{"--register=" + identity, "--kubeconfig=" + kc}); code != 0 {
			t.Fatalf("%s: --register exits %d", when, code)
		}
		p := &networkingv1alpha1.NetworkPlugin{}
		must(t, c.Get(ctx, client.ObjectKey{Name: controller.DefaultPlugin}, p))
		if first == "" {
			first = p.UID
		}
		if p.UID != first || p.Spec.IdentityRef.Name != identity || p.Spec.IdentityRef.UID != sa.UID {
			t.Fatalf("%s: NetworkPlugin %s names %+v, want UID %s and ServiceAccount %s", when, p.UID, p.Spec.IdentityRef, first, sa.UID)
		}
	}
	if code := runMain([]string{"--register=no-such-serviceaccount", "--kubeconfig=" + kc}); code != 1 {
		t.Fatalf("a ServiceAccount the Job may not read: --register exits %d, want 1", code)
	}
	reg, err := client.New(cfg, client.Options{Scheme: controller.Scheme()})
	must(t, err)
	if err := reg.Delete(ctx, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: controller.DefaultPlugin}}); !apierrors.IsForbidden(err) {
		t.Fatalf("the registrar deletes the NetworkPlugin: %v, want Forbidden", err)
	}
}

// TestRunDrivesTheFabricWithItsRBAC runs the controller as the binary
// does, with --kubeconfig acting as the ServiceAccount of the example RBAC
// manifest (with only its permissions and those of core's ClusterRole for
// providers, under core's admission of provider Leases), leader election in --namespace,
// and a reflector that wants passwords (the originators' for the
// controller, the clients' for the host) and GTSM: a Network gets its VNI,
// the NetworkPlugin's status shows subject-fencing; a Machine is delegated to a cell and, once
// its run there is bound, its route reaches a host through the reflector; the host is
// reported ready, in central and in the cell; the cell's Fence is enforced and leaves no route,
// and the host stays ready; central's Fence ends the delegation, and the deleted grant releases its
// lease. It keeps the cells it knows in its ConfigMap: none at first, then the one that runs the
// Machine, then another, of core's cell-apiserver, that it serves with its certificate of the
// providers' CA.
func TestRunDrivesTheFabricWithItsRBAC(t *testing.T) {
	cen := startCentral(t)
	c, ctx := cen.Client, context.Background()
	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "evpn-"}}
	must(t, c.Create(ctx, nsObj))
	ns := nsObj.Name
	// The ServiceAccount is the plugin's registered provider identity, and
	// the controller acts as it, by name and UID.
	sa, err := cen.InstallProvider(ctx, "../../deploy/rbac/ectobase-evpn-controller.yaml", ns)
	must(t, err)

	const password, clientPassword = "originator-secret", "client-secret"
	local, recvAddr := bgptest.Loopback(t), bgptest.Loopback(t)
	port := bgptest.FreePort(t)
	reflector, err := rr.Start(ctx, rr.Config{
		RouterID: "10.255.255.254", ListenAddresses: []string{"127.0.0.1"}, Port: port,
		Clients: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, Originators: []netip.Addr{netip.MustParseAddr(local)},
		HoldTime: 9, KeepaliveInterval: 3, DeferralTime: 120, Password: clientPassword, OriginatorPassword: password, TTLSecurityHops: 1,
	})
	must(t, err)
	t.Cleanup(reflector.Stop)
	rrAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
	pw := filepath.Join(t.TempDir(), "pw")
	must(t, os.WriteFile(pw, []byte(password+"\n"), 0o600))

	// The health probes on a free port.
	probeLis, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	probeAddr := probeLis.Addr().String()
	must(t, probeLis.Close())

	// Two cells: one that runs a Machine, and later one with core's own API.
	site, err := cen.StartSite(ctx, "192.0.2.0/24")
	must(t, err)
	t.Cleanup(func() {
		if err := site.Stop(); err != nil {
			t.Errorf("stopping the cell: %v", err)
		}
	})
	direct := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-direct"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"203.0.113.0/24"}}}
	must(t, c.Create(ctx, direct))
	inCell := centraltest.StartCell(t, runtimev1alpha1.CellObjectReference{Name: direct.Name, UID: direct.UID}, site.ProviderCA)

	dir := shorttmp.Dir(t, "ctl") // unix socket paths are short
	cfg, err := parseFlags([]string{"--kubeconfig=" + kubeconfig(t, cen, "system:serviceaccount:"+sa.Namespace+":"+sa.Name, sa.UID), "--namespace=" + ns, "--vni-range=2000-2099",
		"--router-id=" + local, "--bgp-local-address=" + local, "--rr=" + rrAddr, "--bgp-password-file=" + pw, "--ttl-security-hops=1",
		"--runtime-endpoint=unix://" + filepath.Join(dir, "rt.sock"), "--resync-interval=1s", "--collect-interval=1s",
		"--health-probe-bind-address=" + probeAddr,
		"--cell-certificate-dir=" + site.Provider, "--known-cells=" + t.TempDir(), "--known-cells-configmap=ectobase-providers/ectobase-evpn-known-cells"})
	must(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	// done is closed when run returned; runErr is what it returned.
	// Every log record of a request RBAC refused (an informer's watch, say)
	// fails the test.
	forbidden := refusals{Handler: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}), n: new(atomic.Int32)}
	t.Cleanup(func() {
		if n := forbidden.n.Load(); n > 0 {
			t.Errorf("the controller logged %d requests its RBAC forbids", n)
		}
	})
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = run(runCtx, cfg, slog.New(forbidden))
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(60 * time.Second):
			t.Error("run did not return")
		}
	})
	running := func() {
		t.Helper()
		select {
		case <-done:
			t.Fatalf("the controller stopped: %v", runErr)
		default:
		}
	}
	host := bgptest.Speaker(t, speaker.Config{RouterID: recvAddr, LocalAddress: recvAddr, RRs: []string{rrAddr}, ReceiveOnly: true,
		Password: clientPassword, TTLSecurityHops: 1, HoldTime: 9, KeepaliveInterval: 3})

	must(t, c.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "blue"}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
	eventually(t, "blue Ready", func() bool {
		running()
		n := &evpnv1alpha1.Network{}
		return c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "blue"}, n) == nil && meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady)
	})
	// The probes answer on --health-probe-bind-address.
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get("http://" + probeAddr + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: %s", path, resp.Status)
		}
	}

	// It read the ComputeCells, and kept what it knows of them: neither says yet where it is.
	known := &corev1.ConfigMap{}
	knows := func(what string, cond func(cells string) bool) {
		t.Helper()
		eventually(t, "the known cells: "+what, func() bool {
			running()
			return c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.ProviderNamespace, Name: "ectobase-evpn-known-cells"}, known) == nil && cond(known.Data[providercell.KnownCellsKey])
		})
	}
	knows("none", func(cells string) bool { return cells == "cells: []\n" })
	must(t, site.Publish(ctx))
	knows("the first", func(cells string) bool { return strings.Contains(cells, string(site.Cell.UID)) })

	// Central delegates a Machine to the cell.
	web, err := cen.CreateMachine(ctx, ns, "web", "blue")
	must(t, err)
	grant, err := site.Delegate(ctx, web, 5)
	must(t, err)
	eventually(t, "the grant Delegated", func() bool {
		running()
		ok, err := site.Deliver(ctx, grant)
		must(t, err)
		return ok
	})
	gctx, err := evpncontext.Decode(grant.Status.Context)
	must(t, err)
	if gctx.IP != "10.10.0.2" || gctx.VNI < 2000 || gctx.VNI > 2099 || gctx.MTU != 1450 {
		t.Fatalf("context %+v", gctx)
	}
	plugin, err := cen.PluginRef(ctx)
	must(t, err)
	eventually(t, "the NetworkPlugin to be Ready, which it is only if it can cut off a lost host", func() bool {
		running()
		p := &networkingv1alpha1.NetworkPlugin{}
		return c.Get(ctx, client.ObjectKey{Name: plugin.Name}, p) == nil && meta.IsStatusConditionTrue(p.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady)
	})
	// Host h1 is ready in both APIs: in central, by the controller's RBAC there, and in the cell.
	inCentral, err := cen.Report(ctx, c, site.Cell, "h1", "192.0.2.1")
	must(t, err)
	inSite, err := cen.Report(ctx, site, site.Cell, "h1", "192.0.2.1")
	must(t, err)
	hostReady := func(when string) {
		t.Helper()
		eventually(t, "host h1 ready "+when, func() bool {
			running()
			return centraltest.Readiness(ctx, c, inCentral) == "True" && centraltest.Readiness(ctx, site, inSite) == "True"
		})
	}
	hostReady("at first")
	for _, r := range []*runtimev1alpha1.HostProviderStatus{inCentral, inSite} {
		if p := r.Status.ExclusionGuarantee; p != runtimev1alpha1.ExclusionProvided {
			t.Fatalf("exclusion guarantee %q", p)
		}
	}

	// The cell runs the Machine there.
	na, err := site.Run(ctx, grant, 6, runtimev1alpha1.GrantModeActive)
	must(t, err)
	must(t, site.Bind(ctx, na, "h1", evpncontext.Binding{VTEP: netip.MustParseAddr("192.0.2.1"), MAC: gctx.MAC}.Encode()))
	want := routes.Sorted(routes.Fabric([]routes.Route{{Kind: routes.MACIP, VNI: gctx.VNI, Node: "192.0.2.1", MAC: gctx.MAC, IP: gctx.IP, LocalPref: routes.PrefActive, Epoch: 6}}))
	var got []routes.Route
	eventually(t, "the grant's routes at the host", func() bool {
		running()
		got, _ = host.Routes(ctx)
		return reflect.DeepEqual(got, want)
	})

	enforced := func(at client.Client, f *runtimev1alpha1.Fence) {
		t.Helper()
		eventually(t, "the Fence "+f.Name+" Enforced by evpn", func() bool {
			running()
			return at.Get(ctx, client.ObjectKeyFromObject(f), f) == nil && runtimev1alpha1.Enforced(f, plugin.Name)
		})
	}
	// The host is lost: the cell fences the run.
	f, err := site.Fence(ctx, grant, 6)
	must(t, err)
	enforced(site, f)
	eventually(t, "no route after the Fence", func() bool {
		got, err := host.Routes(ctx)
		return err == nil && len(got) == 0
	})

	// The Machine goes, and an operator has central take it from the cell: central's Fence, of
	// the whole delegation, is enforced with the controller's RBAC there.
	must(t, c.Delete(ctx, web))
	whole := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: runtimev1alpha1.FenceName(f.Spec.MachineRef, grant.Spec.Epoch), Labels: map[string]string{
			runtimev1alpha1.LabelMachineUID: string(web.UID), runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: "5"}},
		Spec: *f.Spec.DeepCopy(),
	}
	whole.Spec.Epoch, whole.Spec.Reason, whole.Spec.HostExclusionRequired = grant.Spec.Epoch, runtimev1alpha1.FenceReasonManual, false
	whole.Spec.DelegatedUpToEpoch, whole.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = grant.Spec.Delegation.UpToEpoch, grant.Spec.Delegation.UpToEpoch
	must(t, c.Create(ctx, whole))
	enforced(c, whole)
	must(t, site.Delete(ctx, na))
	must(t, c.Delete(ctx, grant))
	eventually(t, "the lease released", func() bool {
		running()
		var leases evpnv1alpha1.NetworkLeaseList
		return c.List(ctx, &leases, client.InNamespace(ns)) == nil && len(leases.Items) == 0
	})
	// Its Machine is gone and its delegation over: the
	// backend deletes its FabricSubject.
	eventually(t, "the FabricSubject of the gone Machine deleted", func() bool {
		running()
		var subjects evpnv1alpha1.FabricSubjectList
		return c.List(ctx, &subjects, client.InNamespace(ns)) == nil && len(subjects.Items) == 0
	})
	hostReady("still")
	// The leader held the Lease in --namespace.
	lease := &coordinationv1.Lease{}
	must(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: controller.LeaderElectionID}, lease))
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" {
		t.Fatalf("the leader-election Lease has no holder: %+v", lease.Spec)
	}
	// Another cell comes, core's cell-apiserver, which takes the provider by its certificate of
	// the providers' CA.
	direct.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: inCell.Server, CABundle: inCell.CA}
	must(t, c.Status().Update(ctx, direct))
	knows("both", func(cells string) bool {
		return strings.Contains(cells, string(site.Cell.UID)) && strings.Contains(cells, string(direct.UID))
	})
	there, err := cen.Report(ctx, inCell.CellAgent, runtimev1alpha1.CellObjectReference{Name: direct.Name, UID: direct.UID}, "h1", "203.0.113.1")
	must(t, err)
	eventually(t, "the host of the other cell ready", func() bool {
		running()
		return centraltest.Readiness(ctx, inCell.CellAgent, there) == "True"
	})
	// The networkprovider renewed its provider Lease in
	// --provider-lease-namespace, as this replica.
	provider := &coordinationv1.Lease{}
	must(t, c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName("evpn.ectobase.dev")}, provider))
	hostname, err := os.Hostname()
	must(t, err)
	if h := provider.Spec.HolderIdentity; h == nil || (*h != hostname && *h != os.Getenv("POD_NAME")) || provider.Spec.RenewTime == nil {
		t.Fatalf("the provider Lease %+v: want this replica (%s) as its holder, renewed", provider.Spec, hostname)
	}
}

func TestRunMainExitCodes(t *testing.T) {
	if code := runMain([]string{"--help"}); code != 0 {
		t.Errorf("--help: exit %d", code)
	}
	if code := runMain([]string{"--router-id=10.255.0.2"}); code != 2 {
		t.Errorf("missing flags: exit %d", code)
	}
	if code := runMain(append([]string{"--router-id=10.255.0.2", "--bgp-local-address=10.0.0.21", "--rr=10.0.0.1", "--kubeconfig=/nonexistent"}, forCells...)); code != 1 {
		t.Errorf("a missing kubeconfig: exit %d", code)
	}
}

// refusals counts, into n, the records that tell of a forbidden request.
type refusals struct {
	slog.Handler
	n *atomic.Int32
}

func (r refusals) Handle(ctx context.Context, rec slog.Record) error {
	text := rec.Message
	rec.Attrs(func(a slog.Attr) bool { text += " " + a.Value.String(); return true })
	if strings.Contains(text, "forbidden") {
		r.n.Add(1)
	}
	return r.Handler.Handle(ctx, rec)
}

func (r refusals) WithAttrs(as []slog.Attr) slog.Handler {
	return refusals{Handler: r.Handler.WithAttrs(as), n: r.n}
}

func (r refusals) WithGroup(name string) slog.Handler {
	return refusals{Handler: r.Handler.WithGroup(name), n: r.n}
}

// The chart's default --health-probe-bind-address is $(HOST_IP):8091,
// which on an IPv6 node is a bare IPv6 address and a port: the last colon
// splits off the port, and the address gets its brackets.
func TestHealthProbeBindAddressOfAnIPv6Node(t *testing.T) {
	ok := append([]string{"--router-id=10.255.0.2", "--bgp-local-address=10.0.0.21", "--rr=10.0.0.1"}, forCells...)
	for in, want := range map[string]string{
		"fd00::21:8091":   "[fd00::21]:8091",
		"[fd00::21]:8091": "[fd00::21]:8091",
		"10.0.0.21:8091":  "10.0.0.21:8091",
		":8091":           ":8091",
		"0":               "0",
	} {
		c, err := parseFlags(append(slices.Clone(ok), "--health-probe-bind-address="+in))
		if err != nil || c.options.HealthProbeBindAddress != want {
			t.Errorf("--health-probe-bind-address=%s: %v (%v), want %s", in, c.options.HealthProbeBindAddress, err, want)
		}
	}
}

// --help lists the flags with what they mean, and is no failure.
func TestHelpListsTheFlags(t *testing.T) {
	_, err := parseFlags([]string{"--help"})
	if !errors.Is(err, flag.ErrHelp) || !strings.Contains(err.Error(), "The fabric's AS. (default 65000)") {
		t.Errorf("--help: %v", err)
	}
	if code := runMain([]string{"--help"}); code != 0 {
		t.Errorf("--help: exit %d", code)
	}
}
