// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

const (
	plugin = "evpn.ectobase.dev"
	// base is the epoch of the assignment web.e5; a cell's are 6 and up.
	base = 5
)

// replica starts one controller with the options every replica has, and
// returns what stops it and what it returned.
func replica(t *testing.T, o controller.Options) (stop func(), failed func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	var err error
	go func() {
		defer close(stopped)
		err = controller.Run(ctx, o)
	}()
	stop = func() {
		cancel()
		<-stopped
	}
	t.Cleanup(stop)
	return stop, func() error {
		select {
		case <-stopped:
			return fmt.Errorf("the controller stopped: %w", err)
		default:
			return nil
		}
	}
}

// site is the cell's side of a test: cell A's API, which holds the provider's
// state as well.
type site struct {
	client.Client
	ns, assignment, nic, machine string
	cell                         runtimev1alpha1.CellObjectReference
	context                      []byte
}

func (s *site) labels(epoch int64) map[string]string {
	return map[string]string{runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: s.machine,
		runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch), runtimev1alpha1.LabelProvider: plugin}
}

// host registers host name at address and has evpn assess it for the cell.
func (s *site) host(t *testing.T, name, address string) {
	t.Helper()
	r := &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: name, UID: types.UID("uid-" + name), Generation: name + "-1"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: plugin, UID: "plugin-uid"}, Addresses: []string{address}}}
	must(t, s.Create(context.Background(), r))
}

// run begins epoch on host at address, and returns its grant once it is
// committed there.
func (s *site) run(t *testing.T, epoch int64, host, address, mac string) *runtimev1alpha1.NetworkAttachment {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("web.e%d", epoch)
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: name + ".eth0", Labels: s.labels(epoch), Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"},
			InstanceName: name, InstanceUID: types.UID("i-" + name), Interface: "eth0", CellRef: &s.cell, Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive,
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: types.UID(s.assignment), GrantUID: types.UID(s.nic)}}}
	must(t, s.Create(ctx, na))
	key := client.ObjectKeyFromObject(na)
	eventually(t, na.Name+" Ready in the cell", func() bool {
		return s.Get(ctx, key, na) == nil && na.Status.Phase == runtimev1alpha1.GrantPhaseReady
	})
	eventually(t, na.Name+" bound", func() bool {
		must(t, s.Get(ctx, key, na))
		na.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: host, UID: types.UID("uid-" + host), Generation: host + "-1"}, InstanceUID: na.Spec.InstanceUID, MachineEpoch: epoch}
		na.Status.Binding = &runtimev1alpha1.NetworkBinding{Epoch: epoch, Data: evpncontext.Binding{VTEP: netip.MustParseAddr(address), MAC: mac}.Encode()}
		return s.Status().Update(ctx, na) == nil
	})
	return na
}

// committed waits until na is committed.
func (s *site) committed(t *testing.T, na *runtimev1alpha1.NetworkAttachment) {
	t.Helper()
	defer func() {
		if t.Failed() {
			t.Logf("%s: %+v", na.Name, na.Status)
		}
	}()
	eventually(t, na.Name+" committed", func() bool {
		return s.Get(context.Background(), client.ObjectKeyFromObject(na), na) == nil && na.Status.CommittedEpoch == na.Spec.Epoch
	})
}

// fence fences epoch, whose host was lost at address, and waits until evpn
// enforced it.
func (s *site) fence(t *testing.T, epoch int64, address string) {
	t.Helper()
	f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: fmt.Sprintf("web.e%d", epoch), Labels: s.labels(epoch)},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID(s.machine)}, Epoch: epoch,
			Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: []string{address},
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: types.UID(s.assignment)},
			Network: &runtimev1alpha1.FenceNetwork{MachineUID: types.UID(s.machine), UpToEpoch: epoch, Interfaces: []string{"eth0"},
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: plugin, Interfaces: []string{"eth0"}}}},
			Enforcers: []string{plugin}}}
	must(t, s.Create(context.Background(), f))
	var e *runtimev1alpha1.FenceEnforcerStatus
	defer func() {
		if t.Failed() {
			t.Logf("the Fence's entry: %+v", e)
		}
	}()
	eventually(t, f.Name+" enforced in the cell", func() bool {
		if s.Get(context.Background(), client.ObjectKeyFromObject(f), f) != nil {
			return false
		}
		e = runtimev1alpha1.EnforcerStatus(f, plugin)
		return e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced
	})
}

// machineReads counts a controller's lists and watches of Machines in central. A cached
// client would watch them.
type machineReads struct {
	mu             sync.Mutex
	lists, watches int
}

func (r *machineReads) seen() (lists, watches int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lists, r.watches
}

func (r *machineReads) count(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/machines") {
			r.mu.Lock()
			if req.URL.Query().Has("watch") {
				r.watches++
			} else {
				r.lists++
			}
			r.mu.Unlock()
		}
		return next.RoundTrip(req)
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// noCells is for a controller of a central without cells: nothing is read of it.
func noCells(t *testing.T) providercell.Config {
	t.Helper()
	return cellsConfig(t, "none")
}

// cellsConfig is a configuration with the known cells in the ConfigMap of that name, and
// the default rate of --cell-api-qps and --cell-api-burst.
func cellsConfig(t *testing.T, configMap string) providercell.Config {
	t.Helper()
	c := providercell.Config{CertificateDir: t.TempDir(), KnownCells: t.TempDir(), ConfigMap: types.NamespacedName{Namespace: runtimev1alpha1.ProviderNamespace, Name: configMap}}
	c.API.QPS, c.API.Burst = 50, 100
	return c
}

// knownCells is what the chart gives the controller to serve the cells: the ConfigMap, which
// it may update by its name, and what is mounted: its content, still empty, and the
// certificate, here the one of cfg.
func knownCells(t *testing.T, cfg *rest.Config) providercell.Config {
	t.Helper()
	c := cellsConfig(t, "ectobase-evpn-known-cells")
	must(t, os.WriteFile(filepath.Join(c.CertificateDir, "tls.crt"), cfg.CertData, 0o600))
	must(t, os.WriteFile(filepath.Join(c.CertificateDir, "tls.key"), cfg.KeyData, 0o600))
	return c
}

// TestACellRecoversWithoutCentral: central, with an API server of its own,
// delegates a Machine's interface to cell A, which it finds there while it runs. Then central goes, and stays away
// for the rest:
//   - the leader goes on, and serves the cell;
//   - a second replica with the same configuration, started while central is
//     away, takes over when the first stops;
//   - the cell loses the Machine's host, fences it, and runs the next epoch on
//     another host: its route is the only one.
//
// The provider's state is in the state API alone. Central back, the same
// process serves it again, and the Machine's subject goes with it and its delegation.
func TestACellRecoversWithoutCentral(t *testing.T) {
	ctx := context.Background()
	// Addresses that no other test has: central takes no cell with one at which another
	// cell's Fence cuts a host off.
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"198.51.100.0/24"}}}
	must(t, central.Client.Create(ctx, cc))
	cell := runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}
	siteClient, siteCfg := centraltest.StartSite(t, cell)
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	must(t, siteClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))

	link := centraltest.NewLink(t, provider)
	one, two := bgptest.Loopback(t), bgptest.Loopback(t)
	_, rrAddr := bgptest.RR(t, one, two)
	toCentral, machines := link.Config(provider), &machineReads{}
	toCentral.Wrap(machines.count)
	defer func() {
		if lists, watches := machines.seen(); lists == 0 || watches != 0 {
			t.Errorf("central's Machines were listed %d times and watched %d times: whether one exists has to be read live, not from a cache", lists, watches)
		}
	}()
	recv := bgptest.Loopback(t)
	fabricHost := bgptest.Speaker(t, speaker.Config{RouterID: recv, LocalAddress: recv, RRs: []string{rrAddr}, HoldTime: 9, KeepaliveInterval: 3})
	known := knownCells(t, siteCfg)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: known.ConfigMap.Namespace, Name: known.ConfigMap.Name}}
	must(t, central.Client.Create(ctx, cm))
	options := func(local string) controller.Options {
		return controller.Options{
			Config: rest.CopyConfig(toCentral), StateConfig: rest.CopyConfig(siteCfg),
			Cells: known,
			VNIs:  controller.VNIRange{First: 1000, Last: 1099}, Namespace: ns, RuntimeEndpoint: "unix://" + t.TempDir() + "/rt.sock",
			Speaker:        speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{rrAddr}},
			ResyncInterval: time.Second, CollectInterval: time.Second,
			Log: slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelWarn})),
		}
	}
	stopOne, oneFailed := replica(t, options(one))

	// The cell comes while the controller runs: its broker says where it is.
	cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: strings.TrimSuffix(siteCfg.Host, "/"), CABundle: siteCfg.CAData}
	must(t, central.Client.Status().Update(ctx, cc))
	network := func(name string) {
		t.Helper()
		must(t, central.Client.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
		eventually(t, name+" Ready", func() bool {
			n := &evpnv1alpha1.Network{}
			return central.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, n) == nil && meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady)
		})
	}
	network("blue")

	// Central delegates web's interface.
	web := machineOn(t, ns, "web", "blue")
	s := &site{Client: siteClient, ns: ns, cell: cell, machine: string(web.UID)}
	upTo := &runtimev1alpha1.EpochDelegation{UpToEpoch: base + runtimev1alpha1.DelegatedEpochs}
	asg := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e5", Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: web.UID}, Epoch: base,
			Role: runtimev1alpha1.RoleAssignment, CellRef: &s.cell, Delegation: upTo, Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
	must(t, central.Client.Create(ctx, asg))
	asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive, Subjects: &runtimev1alpha1.DelegatedSubjects{
		Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: plugin, Interfaces: []string{"eth0"}}}}}
	must(t, central.Client.Status().Update(ctx, asg))
	pluginRef, err := central.PluginRef(ctx)
	must(t, err)
	grant := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e5.eth0", Labels: s.labels(base), Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", PluginRef: pluginRef, InstanceName: asg.Name, InstanceUID: asg.UID, Interface: "eth0", CellRef: &s.cell,
			Epoch: base, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo,
			BackendRef: &runtimev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: "blue"}}}
	must(t, central.Client.Create(ctx, grant))
	eventually(t, "web's interface Delegated", func() bool {
		return central.Client.Get(ctx, client.ObjectKeyFromObject(grant), grant) == nil && meta.IsStatusConditionTrue(grant.Status.Conditions, runtimev1alpha1.ConditionDelegated)
	})
	s.assignment, s.nic, s.context = string(asg.UID), string(grant.UID), grant.Status.Context
	guest, err := evpncontext.Decode(s.context)
	must(t, err)
	route := func(node string, epoch uint32) []routes.Route {
		return routes.Fabric([]routes.Route{{Kind: routes.MACIP, VNI: guest.VNI, Node: node, MAC: guest.MAC, IP: guest.IP, LocalPref: routes.PrefActive, Epoch: epoch}})
	}

	// The base grant's copy, as the broker delivers it.
	copied := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: grant.Name, Labels: s.labels(base)}, Spec: *grant.Spec.DeepCopy()}
	copied.Labels[runtimev1alpha1.LabelCentralUID] = s.nic
	must(t, s.Create(ctx, copied))
	copied.Status.Phase, copied.Status.Context = runtimev1alpha1.GrantPhaseReady, s.context
	must(t, s.Status().Update(ctx, copied))

	// The leader kept the cell for the other replica, and Kubernetes shows it that.
	eventually(t, "the cell is among the known ones", func() bool {
		must(t, central.Client.Get(ctx, known.ConfigMap, cm))
		content := cm.Data[providercell.KnownCellsKey]
		must(t, os.WriteFile(filepath.Join(known.KnownCells, providercell.KnownCellsKey), []byte(content), 0o600))
		return strings.Contains(content, string(cell.UID))
	})
	link.Cut(true)
	s.host(t, "h1", "198.51.100.1")
	s.host(t, "h2", "198.51.100.2")
	first := s.run(t, base+1, "h1", "198.51.100.1", guest.MAC)
	s.committed(t, first)
	if !reflect.DeepEqual(first.Status.Context, s.context) {
		t.Fatalf("the cell's context %q, want the delegated %q", first.Status.Context, s.context)
	}
	waitRoutes(t, fabricHost, route("198.51.100.1", base+1))

	// The other replica never saw central.
	_, twoFailed := replica(t, options(two))
	must(t, oneFailed())
	stopOne()
	s.fence(t, base+1, "198.51.100.1")
	second := s.run(t, base+2, "h2", "198.51.100.2", guest.MAC)
	s.committed(t, second)
	waitRoutes(t, fabricHost, route("198.51.100.2", base+2))
	must(t, twoFailed())

	// All of the state is in the state API.
	var inCentral, inState evpnv1alpha1.FabricSubjectList
	must(t, central.Client.List(ctx, &inCentral, client.InNamespace(ns)))
	must(t, siteClient.List(ctx, &inState, client.InNamespace(ns)))
	if len(inCentral.Items) != 0 || len(inState.Items) != 1 {
		t.Fatalf("%d FabricSubjects in central and %d in the state API, want 0 and 1", len(inCentral.Items), len(inState.Items))
	}

	// The Machine goes, and the cell lets go of it. Only the delegation keeps the subject
	// then: with its end the subject is collected.
	link.Cut(false)
	must(t, central.Client.Delete(ctx, web))
	eventually(t, "web is gone", func() bool {
		return apierrors.IsNotFound(central.Client.Get(ctx, client.ObjectKeyFromObject(web), &computev1alpha1.Machine{}))
	})
	for _, na := range []*runtimev1alpha1.NetworkAttachment{first, second} {
		must(t, siteClient.Delete(ctx, na))
		eventually(t, na.Name+" is withdrawn", func() bool {
			return apierrors.IsNotFound(siteClient.Get(ctx, client.ObjectKeyFromObject(na), na))
		})
	}
	waitRoutes(t, fabricHost, nil)
	network("green")
	must(t, twoFailed())
	must(t, siteClient.List(ctx, &inState, client.InNamespace(ns)))
	if len(inState.Items) != 1 {
		t.Fatal("the delegated subject was collected")
	}
	must(t, central.Client.Delete(ctx, grant))
	eventually(t, "the subject is collected", func() bool {
		return siteClient.List(ctx, &inState, client.InNamespace(ns)) == nil && len(inState.Items) == 0
	})
	must(t, twoFailed())
}
