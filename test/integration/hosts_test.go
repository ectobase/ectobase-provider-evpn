// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

func hostIs(t *testing.T, r *runtimev1alpha1.HostProviderStatus, want string) {
	t.Helper()
	last := ""
	eventually(t, r.Spec.HostRef.Name+"'s report "+want, func() bool {
		if s := central.Readiness(context.Background(), r); s != last {
			last = s
			t.Logf("%s's report: %q", r.Spec.HostRef.Name, s)
		}
		return last == want
	})
}

// ownGrant is grant of a Machine only this test has, gone when it ends: the
// controllers of later tests serve every namespace's grants.
func ownGrant(t *testing.T, ns, machine string) *runtimev1alpha1.NetworkAttachment {
	t.Helper()
	na := grant(t, ns, machine, 1, runtimev1alpha1.GrantModeActive)
	t.Cleanup(func() {
		if err := central.Client.Get(context.Background(), client.ObjectKeyFromObject(na), &runtimev1alpha1.NetworkAttachment{}); err == nil {
			deleteGrant(t, na)
		}
	})
	return na
}

// TestTheReflectorGoes: with no route reflector every host's report turns
// not ready, and nothing else changes: not the committed grant, nor the
// stored state, nor the Leader. With the reflector back the hosts are ready
// and the fabric has the same routes.
func TestTheReflectorGoes(t *testing.T) {
	c, ctx := central.Client, context.Background()
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	run := runController(t, ns, false)
	readyNetwork(t, ns, "blue")
	na := ownGrant(t, ns, "reflected")
	gctx := readyContext(t, na)
	bind(t, na, "192.0.2.31", gctx.MAC)
	want := routes.Fabric([]routes.Route{{Kind: routes.MACIP, VNI: gctx.VNI, Node: "192.0.2.31", MAC: gctx.MAC, IP: gctx.IP, LocalPref: routes.PrefActive, Epoch: 1}})
	waitRoutes(t, run.host, want)
	eventually(t, "the grant committed", func() bool {
		return c.Get(ctx, client.ObjectKeyFromObject(na), na) == nil && na.Status.CommittedEpoch == 1
	})
	bound, idle := hostReport(t, "192.0.2.31"), hostReport(t, "192.0.2.32")
	hostIs(t, bound, "True")
	hostIs(t, idle, "True")
	stored := func() (specs []evpnv1alpha1.FabricSubjectSpec) {
		var l evpnv1alpha1.FabricSubjectList
		must(t, c.List(ctx, &l, client.InNamespace(ns)))
		for _, s := range l.Items {
			specs = append(specs, s.Spec)
		}
		return specs
	}
	before := stored()

	run.rr.Stop()
	hostIs(t, bound, "False/"+runtimev1alpha1.ReasonProviderUnavailable)
	hostIs(t, idle, "False/"+runtimev1alpha1.ReasonProviderUnavailable)
	now := &runtimev1alpha1.NetworkAttachment{}
	must(t, c.Get(ctx, client.ObjectKeyFromObject(na), now))
	if !reflect.DeepEqual(now.Status, na.Status) {
		t.Errorf("the grant's status changed without a reflector:\n%+v\nwas\n%+v", now.Status, na.Status)
	}
	if after := stored(); !reflect.DeepEqual(after, before) {
		t.Errorf("the FabricSubjects changed without a reflector: %+v, were %+v", after, before)
	}

	bgptest.RRAt(t, 0, run.rrAddr, run.local)
	hostIs(t, bound, "True")
	hostIs(t, idle, "True")
	waitRoutes(t, run.host, want)
	if err := statusOf(run); err != nil {
		t.Fatalf("the controller: %v", err)
	}
}

// TestAFenceCutsOffOneMachineOfALostHost: the NetworkPlugin's status shows
// subject-fencing, so central recovers a lost host's Machines once evpn enforced
// their Fences, by classes that require host fencing (the default) too. A Fence
// needs no address of the host: it takes its own Machine's route, and the other
// Machine there keeps its own until its Fence. The host stays ready.
func TestAFenceCutsOffOneMachineOfALostHost(t *testing.T) {
	c, ctx := central.Client, context.Background()
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	run := runController(t, ns, false)
	readyNetwork(t, ns, "blue")
	eventually(t, "subject-fencing in the NetworkPlugin's status", func() bool {
		p := &networkingv1alpha1.NetworkPlugin{}
		return c.Get(ctx, client.ObjectKey{Name: "evpn.ectobase.dev"}, p) == nil && slices.Contains(p.Status.Capabilities, networkingv1alpha1.NetworkPluginCapabilitySubjectFencing)
	})
	var want []routes.Route
	for _, machine := range []string{"first", "second"} {
		na := ownGrant(t, ns, machine)
		gctx := readyContext(t, na)
		bind(t, na, "192.0.2.33", gctx.MAC)
		want = append(want, routes.Route{Kind: routes.MACIP, VNI: gctx.VNI, Node: "192.0.2.33", MAC: gctx.MAC, IP: gctx.IP, LocalPref: routes.PrefActive, Epoch: 1})
	}
	waitRoutes(t, run.host, routes.Fabric(want))

	for i, machine := range []string{"first", "second"} {
		e := waitFence(t, createFence(t, ns, machine, 1, runtimev1alpha1.FenceReasonHostLost), runtimev1alpha1.FenceEnforcerEnforced)
		t.Logf("%s: %s", machine, e.Message)
		waitRoutes(t, run.host, routes.Fabric(want[i+1:]))
		hostIs(t, hostReport(t, "192.0.2.33"), "True")
	}
}

// TestAProviderRestartDisturbsNothing: while the controller is gone, and
// while the next one takes over, a host never misses the route of a
// committed grant, and the grant's status stays as it was. The next one
// commits it again with the same binding. Its Fences are not slower.
func TestAProviderRestartDisturbsNothing(t *testing.T) {
	c, ctx := central.Client, context.Background()
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	run := runController(t, ns, false)
	readyNetwork(t, ns, "blue")
	na := ownGrant(t, ns, "restarted")
	gctx := readyContext(t, na)
	bind(t, na, "192.0.2.34", gctx.MAC)
	want := routes.Fabric([]routes.Route{{Kind: routes.MACIP, VNI: gctx.VNI, Node: "192.0.2.34", MAC: gctx.MAC, IP: gctx.IP, LocalPref: routes.PrefActive, Epoch: 1}})
	waitRoutes(t, run.host, want)
	eventually(t, "the grant committed", func() bool {
		return c.Get(ctx, client.ObjectKeyFromObject(na), na) == nil && na.Status.CommittedEpoch == 1
	})
	undisturbed := func(when string, d time.Duration) {
		t.Helper()
		for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			if got, err := run.host.Routes(ctx); err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s the fabric has %+v (%v), want %+v", when, got, err, want)
			}
		}
		now := &runtimev1alpha1.NetworkAttachment{}
		must(t, c.Get(ctx, client.ObjectKeyFromObject(na), now))
		if !reflect.DeepEqual(now.Status, na.Status) {
			t.Fatalf("%s the grant's status is\n%+v\nwas\n%+v", when, now.Status, na.Status)
		}
	}
	run.stop()
	undisturbed("without a controller", 3*time.Second)
	run.start(t, false)
	undisturbed("with the next controller", 15*time.Second)
	hostIs(t, hostReport(t, "192.0.2.34"), "True")
	undisturbed("with the next controller's sessions up", time.Second)

	// The previous one's route is its own now: a Fence need not wait for it to go
	// (30 s, --bgp-graceful-restart-time).
	start := time.Now()
	waitFence(t, createFence(t, ns, "restarted", 1, runtimev1alpha1.FenceReasonHostLost), runtimev1alpha1.FenceEnforcerEnforced)
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("a Fence took %v after a restart", took)
	}
	waitRoutes(t, run.host, nil)
	deleteGrant(t, na) // while there is a controller
}
