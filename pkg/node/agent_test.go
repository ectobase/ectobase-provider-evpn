// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// The agent receives through a receive-only speaker (speaker.Config.ReceiveOnly).
var _ Receiver = (*speaker.Speaker)(nil)

// fabric is a Receiver in memory.
type fabric struct {
	mu     sync.Mutex
	rs     []routes.Route
	synced bool
	err    error
}

func (f *fabric) View(context.Context) ([]routes.Route, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rs, f.synced, f.err
}

func (f *fabric) Synced(context.Context) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.synced, nil
}

func (f *fabric) Watch(context.Context, func()) error { return nil }

func TestReconcileProgramsTheFDBOnceSynced(t *testing.T) {
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	_, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	remote := routes.Route{Kind: routes.MACIP, VNI: 7, Node: "192.0.2.2", MAC: "02:ec:00:00:00:02", IP: "10.1.0.6", LocalPref: routes.PrefActive, Epoch: 1}
	f := &fabric{rs: []routes.Route{remote, {Kind: routes.IMET, VNI: 7, Node: "192.0.2.2"}}}
	a := &Agent{Node: n, Fabric: f, Dataplane: dp, VTEP: vtep}
	must(t, a.Reconcile(context.Background()))
	if dp.Writes != 0 {
		t.Fatal("programmed the FDB before the fabric was synced")
	}
	f.synced = true
	must(t, a.Reconcile(context.Background()))
	got, _ := dp.ReadFDB(7)
	want := dataplane.FDB{
		Flood: []string{"192.0.2.2"}, Unicast: map[string]string{remote.MAC: "192.0.2.2"},
		Ports: map[string]string{remote.MAC: "vx-7", gctx.MAC: TapName("att-1")}, Neigh: map[string]string{"10.1.0.6": remote.MAC},
		Checked: true,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("FDB %+v, want %+v", got, want)
	}
	writes := dp.Writes
	must(t, a.Reconcile(context.Background()))
	if dp.Writes != writes {
		t.Fatal("rewrote an FDB that was right")
	}
	f.synced, f.rs = false, nil // a reflector outage: the kernel keeps its FDB
	must(t, a.Reconcile(context.Background()))
	if got, _ := dp.ReadFDB(7); !reflect.DeepEqual(got, want) {
		t.Fatalf("an unsynced fabric changed the FDB: %+v", got)
	}
	f.synced, f.err = true, errors.New("the session changed") // it cannot tell: nothing changes either
	if err := a.Reconcile(context.Background()); err == nil {
		t.Fatal("Reconcile hides that the view failed")
	}
	if got, _ := dp.ReadFDB(7); !reflect.DeepEqual(got, want) {
		t.Fatalf("a view that failed changed the FDB: %+v", got)
	}
	f.err = nil // back, without the remote: its entries go
	must(t, a.Reconcile(context.Background()))
	if got, _ := dp.ReadFDB(7); len(got.Unicast) != 0 || len(got.Flood) != 0 {
		t.Fatalf("withdrawn routes left entries: %+v", got)
	}
}

// TestOneBrokenVNIDoesNotStopTheOthers: a VNI whose FDB cannot be read or
// written fails alone; every other VNI is programmed, and Reconcile
// reports the failure.
func TestOneBrokenVNIDoesNotStopTheOthers(t *testing.T) {
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	for _, v := range []uint32{7, 8, 9} {
		_, err := n.Attach(context.Background(), attachVNI(fmt.Sprintf("a%d", v), v, fmt.Sprintf("m%d", v)))
		must(t, err)
	}
	var rs []routes.Route
	for _, v := range []uint32{7, 8, 9} {
		rs = append(rs, routes.Route{Kind: routes.MACIP, VNI: v, Node: "192.0.2.2", MAC: fmt.Sprintf("02:ec:00:00:%02x:02", v), IP: "10.1.0.6", LocalPref: routes.PrefActive, Epoch: 1})
	}
	failOn(dp, "ReadFDB 7", "WriteFDB 8")
	a := &Agent{Node: n, Fabric: &fabric{rs: rs, synced: true}, Dataplane: dp, VTEP: vtep}
	if err := a.Reconcile(context.Background()); err == nil {
		t.Fatal("Reconcile hid the broken VNIs")
	}
	dp.Fail = nil
	if got, _ := dp.ReadFDB(9); got.Unicast[rs[2].MAC] != "192.0.2.2" {
		t.Fatalf("VNI 9 was not programmed because VNIs 7 and 8 failed: %+v", got)
	}
}

// TestEveryRetrySaysThatSendersAreUnchecked: while an entry of an adopted device
// cannot be written, its source check stays off, and each reconcile says so; not
// for a device that is checked.
func TestEveryRetrySaysThatSendersAreUnchecked(t *testing.T) {
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	for _, v := range []uint32{7, 8} {
		_, err := n.Attach(context.Background(), attachVNI(fmt.Sprintf("a%d", v), v, fmt.Sprintf("m%d", v)))
		must(t, err)
	}
	must(t, dp.WriteFDB(7, dataplane.FDB{}, dataplane.FDB{})) // an older agent's
	a := &Agent{Node: n, Fabric: &fabric{synced: true}, Dataplane: dp, VTEP: vtep}
	failOn(dp, "WriteFDB 7", "WriteFDB 8")
	for range 2 {
		err := a.Reconcile(context.Background())
		if err == nil || strings.Count(err.Error(), "senders stay unchecked") != 1 || !strings.Contains(err.Error(), "VNI 7: its senders stay unchecked") {
			t.Fatalf("Reconcile = %v, want it to name VNI 7 alone as unchecked", err)
		}
	}
	dp.Fail = nil
	must(t, a.Reconcile(context.Background()))
	if got, _ := dp.ReadFDB(7); !got.Checked {
		t.Fatalf("VNI 7 is still unchecked: %+v", got)
	}
}

// TestReconcilesSoonAfterSync: the fabric becomes synced without an event
// (an End-of-RIB: GoBGP records it after notifying its watchers, and no
// best path changes); the agent programs the FDB within a second, not at
// its next tick.
func TestReconcilesSoonAfterSync(t *testing.T) {
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	_, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	remote := routes.Route{Kind: routes.MACIP, VNI: 7, Node: "192.0.2.2", MAC: "02:ec:00:00:00:02", IP: "10.1.0.6", LocalPref: routes.PrefActive, Epoch: 1}
	f := &fabric{rs: []routes.Route{remote}}
	a := &Agent{Node: n, Fabric: f, Dataplane: dp, VTEP: vtep, Interval: time.Minute}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = a.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	time.Sleep(100 * time.Millisecond)
	f.mu.Lock()
	f.synced = true
	f.mu.Unlock()
	for end := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		if got, _ := dp.ReadFDB(7); got.Unicast[remote.MAC] == remote.Node {
			return
		}
		if time.Now().After(end) {
			t.Fatal("the FDB was not programmed within 1 s of the fabric's sync")
		}
	}
}

// slowWatch is a fabric whose Watch takes a moment, as GoBGP's does.
type slowWatch struct{ *fabric }

func (s slowWatch) Watch(context.Context, func()) error {
	time.Sleep(100 * time.Millisecond)
	return nil
}

// TestRunAndAttachDoNotRace: the Node serves before or while the agent
// starts; Attach calls the agent's kick (run with -race).
func TestRunAndAttachDoNotRace(t *testing.T) {
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	a := &Agent{Node: n, Fabric: slowWatch{&fabric{synced: true}}, Dataplane: dp, VTEP: vtep, Interval: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = a.Run(ctx); close(done) }()
	for i := range 20 {
		if i == 5 {
			time.Sleep(20 * time.Millisecond) // Run is in Watch
		}
		req := attachVNI(fmt.Sprintf("r%d", i), 7, fmt.Sprintf("m%d", i))
		withMAC(req, fmt.Sprintf("02:ec:00:01:00:%02x", i)) // a MAC of its own
		_, err := n.Attach(context.Background(), req)
		must(t, err)
	}
	cancel()
	<-done
}

// TestProgramsSoonAfterTheReflectorsEndOfRIB: with a real receive-only
// speaker, a reflector and an originator, the FDB is programmed within a
// second of the speaker becoming synced (the agent's interval is a
// minute).
func TestProgramsSoonAfterTheReflectorsEndOfRIB(t *testing.T) {
	b := bgptest.Loopback(t)
	_, addr := bgptest.RR(t, b)
	remote := routes.Route{Kind: routes.MACIP, VNI: 7, Node: "192.0.2.2", MAC: "02:ec:00:00:00:02", IP: "10.1.0.6", LocalPref: routes.PrefActive, Epoch: 1}
	bgptest.Speaker(t, speaker.Config{RouterID: b, LocalAddress: b, RRs: []string{addr}, OriginateOnly: true}, remote, routes.Route{Kind: routes.IMET, VNI: 7, Node: "192.0.2.2"})
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	_, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	h := bgptest.Loopback(t)
	sp, err := speaker.Start(context.Background(), speaker.Config{RouterID: h, LocalAddress: h, RRs: []string{addr}, ReceiveOnly: true})
	must(t, err)
	t.Cleanup(sp.Close)
	a := &Agent{Node: n, Fabric: sp, Dataplane: dp, VTEP: vtep, Interval: time.Minute}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = a.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	must(t, sp.Connect(context.Background()))
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if ok, _ := sp.Synced(context.Background()); ok {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the speaker never synced")
		}
	}
	for end := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		if got, _ := dp.ReadFDB(7); got.Unicast[remote.MAC] == remote.Node {
			return
		}
		if time.Now().After(end) {
			t.Fatal("the FDB was not programmed within 1 s of the speaker's sync")
		}
	}
}

// TestDetachLetsGoOfTheMAC: an attachment that ended while its host was away
// keeps its MAC there until its Detach, also when the MAC has a new holder
// elsewhere at a lower epoch (a known gap). The Detach leaves nothing of it: no
// tap, DHCP server or entry, and the MAC is where its route says, after a restart
// of the agent too.
func TestDetachLetsGoOfTheMAC(t *testing.T) {
	ctx, dir, dp := context.Background(), t.TempDir(), dataplane.NewFake()
	n, d := newNode(t, dir, dp)
	_, err := n.Attach(ctx, attachReq("old", 5, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	beside := attachVNI("beside", 7, "m2")
	withMAC(beside, "02:ec:00:00:00:02")
	_, err = n.Attach(ctx, beside)
	must(t, err)
	next := routes.Route{Kind: routes.MACIP, VNI: 7, Node: "192.0.2.2", MAC: gctx.MAC, IP: gctx.IP, LocalPref: routes.PrefActive, Epoch: 1}
	f := &fabric{synced: true, rs: []routes.Route{next, {Kind: routes.IMET, VNI: 7, Node: next.Node}}}
	a := &Agent{Node: n, Fabric: f, Dataplane: dp, VTEP: vtep}
	must(t, a.Reconcile(ctx))
	if got, _ := dp.ReadFDB(7); got.Ports[gctx.MAC] != TapName("old") || got.Unicast[gctx.MAC] != "" {
		t.Fatalf("before the Detach: %+v; did the known gap close? Say so in docs/how-it-works/limits.md", got)
	}

	_, err = n.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: "old", Subject: subj, Epoch: 5})
	must(t, err)
	want := dataplane.FDB{
		Flood: []string{next.Node}, Unicast: map[string]string{gctx.MAC: next.Node},
		Ports: map[string]string{gctx.MAC: "vx-7", "02:ec:00:00:00:02": TapName("beside")}, Neigh: map[string]string{gctx.IP: gctx.MAC},
		Checked: true,
	}
	for range 2 {
		must(t, a.Reconcile(ctx))
		if got, _ := dp.ReadFDB(7); !reflect.DeepEqual(got, want) {
			t.Fatalf("after the Detach: %+v, want %+v", got, want)
		}
		if taps, _ := dp.Taps(); !reflect.DeepEqual(taps, []string{TapName("beside")}) || !reflect.DeepEqual(d.taps(), taps) {
			t.Fatalf("after the Detach: taps %v, DHCP on %v", taps, d.taps())
		}
		n.Close()
		n, d = newNode(t, dir, dp)
		a.Node = n
	}
}
