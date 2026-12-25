// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package integration runs ectobase-evpn-controller's Run against central
// (core's aggregated apiserver and the evpn CRDs) and an in-process route
// reflector, with core's networkprovider inside it: a grant is prepared,
// committed once bound, promoted at switch-over, and fenced, and the
// fabric's routes follow.
package integration

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"reflect"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

var central *centraltest.Central

// provider acts as the plugin's registered provider identity: the
// controller's config (central admits its Fence entries only from it).
var provider *rest.Config

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set: run the tests with make test")
		os.Exit(1)
	}
	var err error
	if central, err = centraltest.Start(os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "starting central:", err)
		os.Exit(1)
	}
	if provider, err = central.ProviderConfig(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "registering the provider identity:", err)
		_ = central.Stop()
		os.Exit(1)
	}
	code := m.Run()
	if err := central.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "stopping central:", err)
	}
	os.Exit(code)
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

// grant creates, as the instance controller and the scheduler would, the
// placed NetworkAttachment <machine>.e<epoch>.eth0 of Machine m-<machine>
// on the Network blue.
func grant(t *testing.T, ns, machine string, epoch int64, mode runtimev1alpha1.GrantMode) *runtimev1alpha1.NetworkAttachment {
	t.Helper()
	instance, err := centraltest.EnsureInstance(context.Background(), central.Client, ns, fmt.Sprintf("%s.e%d", machine, epoch), centraltest.CellA())
	must(t, err)
	plugin, err := central.PluginRef(context.Background())
	must(t, err)
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("%s.e%d.eth0", machine, epoch), Labels: map[string]string{
			runtimev1alpha1.LabelProvider: "evpn.ectobase.dev", runtimev1alpha1.LabelMachine: machine,
			runtimev1alpha1.LabelMachineUID: "m-" + machine, runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
		}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", PluginRef: plugin, InstanceName: fmt.Sprintf("%s.e%d", machine, epoch), InstanceUID: instance, Interface: "eth0", Epoch: epoch, Mode: mode,
			BackendRef: &runtimev1alpha1.TypedObjectReference{APIGroup: evpnv1alpha1.Group, Kind: evpnv1alpha1.KindNetwork, Name: "blue"},
			CellRef:    centraltest.CellA(),
		},
	}
	must(t, central.Client.Create(context.Background(), na))
	return na
}

// readyContext waits until na is Ready and returns its context.
func readyContext(t *testing.T, na *runtimev1alpha1.NetworkAttachment) evpncontext.Context {
	t.Helper()
	eventually(t, na.Name+" Ready", func() bool {
		return central.Client.Get(context.Background(), client.ObjectKeyFromObject(na), na) == nil && na.Status.Phase == runtimev1alpha1.GrantPhaseReady
	})
	c, err := evpncontext.Decode(na.Status.Context)
	must(t, err)
	return c
}

// bind has na plumbed on the host with the VTEP vtep, as the broker
// reflects it: the host is reported to evpn, and na bound there.
func bind(t *testing.T, na *runtimev1alpha1.NetworkAttachment, vtep, mac string) {
	t.Helper()
	hostReport(t, vtep)
	must(t, central.Bind(context.Background(), na, "h-"+vtep, evpncontext.Binding{VTEP: netip.MustParseAddr(vtep), MAC: mac}.Encode()))
}

// hostReport is evpn's report on the host with the VTEP vtep.
func hostReport(t *testing.T, vtep string) *runtimev1alpha1.HostProviderStatus {
	t.Helper()
	r, err := central.Report(context.Background(), "h-"+vtep, vtep)
	must(t, err)
	return r
}

func waitRoutes(t *testing.T, sp *speaker.Speaker, want []routes.Route) {
	t.Helper()
	want = routes.Sorted(want)
	var got []routes.Route
	defer func() {
		if t.Failed() {
			t.Logf("the fabric's last routes: %+v", got)
		}
	}()
	eventually(t, fmt.Sprintf("the fabric's routes %+v", want), func() bool {
		got, _ = sp.Routes(context.Background())
		return len(got)+len(want) == 0 || reflect.DeepEqual(got, want)
	})
}

// controllerRun is a controller.Run in a test, on its own reflector, with
// a receiving host's speaker.
type controllerRun struct {
	ns string
	rr *rr.RR
	// rrAddr is the reflector's address, local the controller's.
	rrAddr, local string
	host          *speaker.Speaker
	// stopped is closed when Run returned; err is what it returned.
	stopped chan struct{}
	err     error
	// stop cancels Run and waits for it.
	stop func()
}

// runController runs the controller in namespace ns until the test ends.
func runController(t *testing.T, ns string, leaderElection bool) *controllerRun {
	t.Helper()
	local := bgptest.Loopback(t)
	r, rrAddr := bgptest.RR(t, local)
	run := &controllerRun{ns: ns, rr: r, rrAddr: rrAddr, local: local}
	run.start(t, leaderElection)
	recvAddr := bgptest.Loopback(t)
	run.host = bgptest.Speaker(t, speaker.Config{RouterID: recvAddr, LocalAddress: recvAddr, RRs: []string{rrAddr}, HoldTime: 9, KeepaliveInterval: 3})
	return run
}

// start runs the controller until the test ends or run.stop, on run's
// reflector: again, after run.stop.
func (run *controllerRun) start(t *testing.T, leaderElection bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	run.stopped = make(chan struct{})
	go func() {
		defer close(run.stopped)
		run.err = controller.Run(ctx, controller.Options{
			Config: provider, Cells: noCells(t), VNIs: controller.VNIRange{First: 1000, Last: 1099},
			Namespace: run.ns, RuntimeEndpoint: "unix://" + t.TempDir() + "/rt.sock",
			Speaker:        speaker.Config{RouterID: run.local, LocalAddress: run.local, RRs: []string{run.rrAddr}},
			ResyncInterval: time.Second, CollectInterval: time.Second, DisableLeaderElection: !leaderElection,
		})
	}()
	run.stop = func() {
		cancel()
		<-run.stopped
	}
	t.Cleanup(run.stop)
}

// TestControllerDrivesTheFabric: the flow of driveTheFabric, without
// leader election.
func TestControllerDrivesTheFabric(t *testing.T) {
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	run := runController(t, ns, false)
	releaseGrants(t, ns, driveTheFabric(t, run))
	if err := statusOf(run); err != nil {
		t.Fatalf("the controller: %v", err)
	}
}

// statusOf returns run's error, nil while it runs.
func statusOf(run *controllerRun) error {
	select {
	case <-run.stopped:
		if run.err == nil {
			return errors.New("the controller stopped")
		}
		return run.err
	default:
		return nil
	}
}

// TestControllerDrivesTheFabricAsLeader: with leader election, after a
// previous leader (the Lease's leaseTransitions 4, the FabricEpoch 9):
// the flow of driveTheFabric, the FabricSubjects written with the leader
// token 10 (the FabricEpoch's next, not the Lease's); then the Lease is
// taken away, and Run stops the speaker itself (its session to the
// reflector drops) and returns.
func TestControllerDrivesTheFabricAsLeader(t *testing.T) {
	c := central.Client
	ctx := context.Background()
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	lease := previousLeader(t, ns)
	must(t, c.Create(ctx, &evpnv1alpha1.FabricEpoch{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: evpnv1alpha1.FabricEpochName}, Spec: evpnv1alpha1.FabricEpochSpec{Epoch: 9}}))
	run := runController(t, ns, true)
	grants := driveTheFabric(t, run)
	// Before the grants go: once they are released the controller deletes their
	// FabricSubjects, as no Machine has them (Options.CollectInterval).
	var subjects evpnv1alpha1.FabricSubjectList
	must(t, c.List(ctx, &subjects, client.InNamespace(ns)))
	if len(subjects.Items) == 0 {
		t.Fatal("no FabricSubject")
	}
	for _, s := range subjects.Items {
		if s.Spec.LeaderToken != 10 {
			t.Fatalf("FabricSubject %s has leader token %d, want 10", s.Name, s.Spec.LeaderToken)
		}
	}
	releaseGrants(t, ns, grants)
	if n, err := run.rr.Established(ctx); err != nil || n != 2 {
		t.Fatalf("%d established sessions (%v), want the controller's and the host's", n, err)
	}

	// Another replica takes the Lease.
	eventually(t, "the Lease taken", func() bool {
		if c.Get(ctx, client.ObjectKeyFromObject(lease), lease) != nil {
			return false
		}
		lease.Spec.HolderIdentity, lease.Spec.LeaseDurationSeconds = ptr.To("thief"), ptr.To[int32](3600)
		lease.Spec.RenewTime = &metav1.MicroTime{Time: time.Now()}
		lease.Spec.LeaseTransitions = ptr.To(*lease.Spec.LeaseTransitions + 1)
		return c.Update(ctx, lease) == nil
	})
	select {
	case <-run.stopped:
	case <-time.After(60 * time.Second):
		t.Fatal("Run kept running without the Lease")
	}
	if run.err == nil {
		t.Fatal("Run returned no error after it lost the Lease")
	}
	t.Logf("Run returned: %v", run.err)
	// The speaker is stopped when Run returns; the reflector sees its
	// session close a moment later.
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		n, err := run.rr.Established(ctx)
		if err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("3 s after Run returned %d sessions are established (%v): the deposed leader's speaker still runs", n, err)
		}
	}
}

// driveTheFabric: a Network gets its VNI; a grant on it is prepared with a
// lease, committed once bound (its route reaches the fabric), a migration
// target is committed at the target preference and promoted at
// switch-over, and a Fence of the old epoch with the lost host's address
// leaves no route of that host once it is enforced. It returns the grants,
// which are still there.
func driveTheFabric(t *testing.T, run *controllerRun) []*runtimev1alpha1.NetworkAttachment {
	t.Helper()
	c := central.Client
	ctx := context.Background()
	nsObj, host := run.ns, run.host
	must(t, c.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: nsObj, Name: "blue"}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
	eventually(t, "blue Ready", func() bool {
		if err := statusOf(run); err != nil {
			t.Fatalf("the controller stopped: %v", err)
		}
		n := &evpnv1alpha1.Network{}
		return c.Get(ctx, client.ObjectKey{Namespace: nsObj, Name: "blue"}, n) == nil && meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady)
	})

	e1 := grant(t, nsObj, "web", 1, runtimev1alpha1.GrantModeActive)
	ctx1 := readyContext(t, e1)
	if ctx1.IP != "10.10.0.2" || ctx1.VNI < 1000 || ctx1.MTU != 1450 {
		t.Fatalf("context %+v", ctx1)
	}
	bind(t, e1, "192.0.2.1", ctx1.MAC)
	macip := func(node string, epoch, pref uint32) routes.Route {
		return routes.Route{Kind: routes.MACIP, VNI: ctx1.VNI, Node: node, MAC: ctx1.MAC, IP: ctx1.IP, LocalPref: pref, Epoch: epoch}
	}
	waitRoutes(t, host, routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive)}))

	// A live migration to 192.0.2.2: the target has the same lease.
	e2 := grant(t, nsObj, "web", 2, runtimev1alpha1.GrantModeMigrationTarget)
	if ctx2 := readyContext(t, e2); ctx2 != ctx1 {
		t.Fatalf("the target's context %+v, want the source's %+v", ctx2, ctx1)
	}
	bind(t, e2, "192.0.2.2", ctx1.MAC)
	waitRoutes(t, host, routes.Fabric([]routes.Route{macip("192.0.2.1", 1, routes.PrefActive), macip("192.0.2.2", 2, routes.PrefTarget)}))
	// The switch-over: the lifecycle controller turns the target Active.
	eventually(t, "the switch-over", func() bool {
		must(t, c.Get(ctx, client.ObjectKeyFromObject(e2), e2))
		e2.Spec.Mode = runtimev1alpha1.GrantModeActive
		return c.Update(ctx, e2) == nil
	})
	waitRoutes(t, host, routes.Fabric([]routes.Route{macip("192.0.2.2", 2, routes.PrefActive)}))

	// The host at 192.0.2.2 is lost: the Fence of epoch 2, with its address.
	fenceHost(t, nsObj, "web", 2, "192.0.2.2", host)
	return []*runtimev1alpha1.NetworkAttachment{e1, e2}
}

// releaseGrants deletes the grants, all of namespace ns, and waits until their
// leases are gone: withdrawn, and the lease with the last.
func releaseGrants(t *testing.T, ns string, grants []*runtimev1alpha1.NetworkAttachment) {
	t.Helper()
	c := central.Client
	ctx := context.Background()
	for _, na := range grants {
		must(t, c.Delete(ctx, na))
	}
	eventually(t, "the lease released", func() bool {
		var leases evpnv1alpha1.NetworkLeaseList
		return c.List(ctx, &leases, client.InNamespace(ns)) == nil && len(leases.Items) == 0
	})
}

// fenceHost fences machine's grants up to epoch, with the lost host's
// address, waits until evpn enforced the Fence and checks that host's
// speaker has no route 2 s later: the backend reports a Fence only once
// its speaker holds no route of it.
func fenceHost(t *testing.T, ns, machine string, epoch int64, addr string, host *speaker.Speaker) {
	t.Helper()
	ctx := context.Background()
	waitFence(t, createFence(t, ns, machine, epoch, runtimev1alpha1.FenceReasonHostLost, addr), runtimev1alpha1.FenceEnforcerEnforced)
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if got, err := host.Routes(ctx); err == nil && len(got) == 0 {
			break
		}
		if time.Now().After(deadline) {
			got, _ := host.Routes(ctx)
			t.Fatalf("2 s after the Fence was enforced the fabric still has %+v", got)
		}
	}
}

// waitFence waits until evpn's entry of f has phase, and returns it.
func waitFence(t *testing.T, f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase) *runtimev1alpha1.FenceEnforcerStatus {
	t.Helper()
	var e *runtimev1alpha1.FenceEnforcerStatus
	eventually(t, "the Fence "+string(phase)+" by evpn", func() bool {
		if central.Client.Get(context.Background(), client.ObjectKeyFromObject(f), f) != nil {
			return false
		}
		e = runtimev1alpha1.EnforcerStatus(f, "evpn.ectobase.dev")
		return e != nil && e.Phase == phase
	})
	return e
}

// createFence creates the Fence of machine's epoch for reason, whose host
// was lost at addrs.
func createFence(t *testing.T, ns, machine string, epoch int64, reason runtimev1alpha1.FenceReason, addrs ...string) *runtimev1alpha1.Fence {
	t.Helper()
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("%s.e%d", machine, epoch), Labels: map[string]string{
			runtimev1alpha1.LabelMachineUID: "m-" + machine, runtimev1alpha1.LabelMachine: machine, runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch)}},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: types.UID("m-" + machine)}, Epoch: epoch, Reason: reason,
			Network: &runtimev1alpha1.FenceNetwork{MachineUID: types.UID("m-" + machine), UpToEpoch: epoch, Interfaces: []string{"eth0"},
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn.ectobase.dev", Interfaces: []string{"eth0"}}}},
			Enforcers: []string{"evpn.ectobase.dev"}, HostAddresses: addrs,
			HostExclusionRequired: reason == runtimev1alpha1.FenceReasonHostLost, // as central sets it
		},
	}
	must(t, central.Client.Create(context.Background(), f))
	return f
}

// previousLeader creates the leader-election Lease of ns as a previous
// leader left it, expired, after 4 transitions.
func previousLeader(t *testing.T, ns string) *coordinationv1.Lease {
	t.Helper()
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: controller.LeaderElectionID},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptr.To("previous"), LeaseDurationSeconds: ptr.To[int32](1), LeaseTransitions: ptr.To[int32](4),
			AcquireTime: &metav1.MicroTime{Time: time.Now().Add(-time.Hour)}, RenewTime: &metav1.MicroTime{Time: time.Now().Add(-time.Hour)},
		},
	}
	must(t, central.Client.Create(context.Background(), lease))
	return lease
}

// TestALeaderAfterTheLeaseWasDeleted (re-review I2): a leader wrote the
// FabricSubjects; the operator deletes the leader-election Lease (its
// leaseTransitions start at 0 again) and the FabricEpoch. The next leader
// still writes: it restores the route and enforces a Fence.
func TestALeaderAfterTheLeaseWasDeleted(t *testing.T) {
	c := central.Client
	ctx := context.Background()
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	lease := previousLeader(t, ns)
	first := runController(t, ns, true)
	must(t, c.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "blue"}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
	e1 := grant(t, ns, "web", 1, runtimev1alpha1.GrantModeActive)
	ctx1 := readyContext(t, e1)
	bind(t, e1, "192.0.2.1", ctx1.MAC)
	want := routes.Fabric([]routes.Route{{Kind: routes.MACIP, VNI: ctx1.VNI, Node: "192.0.2.1", MAC: ctx1.MAC, IP: ctx1.IP, LocalPref: routes.PrefActive, Epoch: 1}})
	waitRoutes(t, first.host, want)
	first.stop()

	must(t, c.Delete(ctx, lease))
	if err := c.Delete(ctx, &evpnv1alpha1.FabricEpoch{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: evpnv1alpha1.FabricEpochName}}); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	second := runController(t, ns, true)
	waitRoutes(t, second.host, want)
	fenceHost(t, ns, "web", 1, "192.0.2.1", second.host)
	if err := statusOf(second); err != nil {
		t.Fatalf("the controller: %v", err)
	}
}
