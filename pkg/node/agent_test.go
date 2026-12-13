// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"reflect"
	"sync"
	"testing"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"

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
}

func (f *fabric) Routes(context.Context) ([]routes.Route, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rs, nil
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
	f.synced = true // back, without the remote: its entries go
	must(t, a.Reconcile(context.Background()))
	if got, _ := dp.ReadFDB(7); len(got.Unicast) != 0 || len(got.Flood) != 0 {
		t.Fatalf("withdrawn routes left entries: %+v", got)
	}
}
