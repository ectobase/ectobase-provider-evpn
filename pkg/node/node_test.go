// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

var vtep = netip.MustParseAddr("192.0.2.1")

// fakeDHCP records the DHCP servers running.
type fakeDHCP struct {
	mu      sync.Mutex
	running map[string]dhcpd.Lease
}

type closer func() error

func (c closer) Close() error { return c() }

func (f *fakeDHCP) serve(tap string, l dhcpd.Lease, _ *slog.Logger) (io.Closer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.running[tap] = l
	return closer(func() error {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.running, tap)
		return nil
	}), nil
}

func (f *fakeDHCP) taps() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for t := range f.running {
		out = append(out, t)
	}
	slices.Sort(out)
	return out
}

func newNode(t *testing.T, dir string, dp dataplane.Dataplane) (*Node, *fakeDHCP) {
	t.Helper()
	d := &fakeDHCP{running: map[string]dhcpd.Lease{}}
	n, err := New(Config{VTEP: vtep, StateDir: dir, Dataplane: dp, DHCP: d.serve, TapQueues: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	return n, d
}

var (
	subj  = &corev1alpha1.NetworkSubject{MachineId: "m1", Interface: "eth0"}
	gctx  = evpncontext.Context{VNI: 7, MAC: "02:ec:00:00:00:01", IP: "10.1.0.5", PrefixLen: 24, MTU: 1450}
	tapOK = []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER, corev1alpha1.DeviceKind_DEVICE_KIND_TAP}
)

func attachReq(id string, epoch int64, mode corev1alpha1.GrantMode) *networknodev1alpha1.AttachRequest {
	return &networknodev1alpha1.AttachRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode, Context: gctx.Encode(), AcceptedDeviceKinds: tapOK}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestAttachPlumbsATapWithItsLease(t *testing.T) {
	dp := dataplane.NewFake()
	n, d := newNode(t, t.TempDir(), dp)
	resp, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	want := &networknodev1alpha1.AttachResponse{
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: TapName("att-1"), Queues: 2}}},
		Mac:    gctx.MAC, Mtu: 1450, Node: "192.0.2.1",
	}
	if !proto.Equal(resp, want) {
		t.Fatalf("Attach = %v, want %v", resp, want)
	}
	if vnis, _ := dp.VNIs(); !reflect.DeepEqual(vnis, []uint32{7}) {
		t.Fatalf("VNIs %v", vnis)
	}
	if taps, _ := dp.Taps(); !reflect.DeepEqual(taps, []string{TapName("att-1")}) || !reflect.DeepEqual(d.taps(), taps) {
		t.Fatalf("taps %v, DHCP on %v", taps, d.taps())
	}
	if l := d.running[TapName("att-1")]; l.Prefix != netip.MustParsePrefix("10.1.0.5/24") || l.MAC.String() != gctx.MAC || l.MTU != 1450 {
		t.Fatalf("lease %+v", l)
	}
	if got := n.Locals(); !reflect.DeepEqual(got, map[uint32][]dataplane.Local{7: {{MAC: gctx.MAC, Tap: TapName("att-1"), Active: true, Epoch: 1}}}) {
		t.Fatalf("Locals %+v", got)
	}
	again, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	if err != nil || !proto.Equal(again, resp) {
		t.Fatalf("a repeated Attach: %v, %v", again, err)
	}
	other := attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	other.Mac = "02:ec:00:00:00:99"
	if _, err := n.Attach(context.Background(), other); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Attach with another mac: %v, want CONFLICT", err)
	}
	vu := attachReq("att-2", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	vu.AcceptedDeviceKinds = []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER}
	if _, err := n.Attach(context.Background(), vu); eristatus.Reason(err) != eristatus.ReasonUnsupported {
		t.Fatalf("vhost-user only: %v, want UNSUPPORTED", err)
	}
}

func TestPromoteMakesTheMACLocal(t *testing.T) {
	n, _ := newNode(t, t.TempDir(), dataplane.NewFake())
	_, err := n.Attach(context.Background(), attachReq("att-2", 2, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET))
	must(t, err)
	if got := n.Locals()[7]; len(got) != 1 || got[0].Active {
		t.Fatalf("a target: %+v, want inactive", got)
	}
	_, err = n.Promote(context.Background(), &networknodev1alpha1.PromoteRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
	must(t, err)
	if got := n.Locals()[7]; !got[0].Active {
		t.Fatalf("promoted: %+v, want active", got)
	}
}

func TestDetachRemovesTheTapAndTheLastVNIDevices(t *testing.T) {
	dp := dataplane.NewFake()
	n, d := newNode(t, t.TempDir(), dp)
	_, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	_, err = n.Attach(context.Background(), attachReq("att-2", 2, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET))
	must(t, err)
	_, err = n.Detach(context.Background(), &networknodev1alpha1.DetachRequest{AttachmentId: "att-1", Subject: subj, Epoch: 1})
	must(t, err)
	if taps, _ := dp.Taps(); !reflect.DeepEqual(taps, []string{TapName("att-2")}) {
		t.Fatalf("taps after one Detach: %v", taps)
	}
	if vnis, _ := dp.VNIs(); len(vnis) != 1 {
		t.Fatalf("VNI devices gone with an attachment left: %v", vnis)
	}
	_, err = n.Detach(context.Background(), &networknodev1alpha1.DetachRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
	must(t, err)
	if vnis, _ := dp.VNIs(); len(vnis) != 0 || len(d.taps()) != 0 {
		t.Fatalf("after the last Detach: VNIs %v, DHCP on %v", vnis, d.taps())
	}
	_, err = n.Detach(context.Background(), &networknodev1alpha1.DetachRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
	must(t, err)
}

// TestRestartReadoptsAndSweeps: a new Node on the same state directory
// keeps the attachments (and answers a repeated Attach the same), plumbs
// them again, and removes a tap of no attachment.
func TestRestartReadoptsAndSweeps(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	resp, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	n.Close()
	stray := dataplane.Tap{Name: "ectostray0000", VNI: 7, MTU: 1450, Queues: 1, Guard: dataplane.Guard{
		MAC: net.HardwareAddr{2, 0xec, 0, 0, 0, 0x99}, IP: netip.MustParseAddr("10.1.0.99"), ServerMAC: ServerMAC(7), ServerIP: netip.MustParseAddr("10.1.0.1"),
	}}
	must(t, dp.EnsureTap(stray))
	n2, d2 := newNode(t, dir, dp)
	if taps, _ := dp.Taps(); !reflect.DeepEqual(taps, []string{TapName("att-1")}) || !reflect.DeepEqual(d2.taps(), taps) {
		t.Fatalf("after the restart taps %v, DHCP on %v", taps, d2.taps())
	}
	again, err := n2.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	if err != nil || !proto.Equal(again, resp) {
		t.Fatalf("Attach after the restart: %v, %v", again, err)
	}
	if _, err := n2.Attach(context.Background(), attachReq("att-0", 0+1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("a second holder at the restored active epoch: %v, want CONFLICT (the tracker came back)", err)
	}
}

// TestAnotherVTEPIsRefusedWhileAttached: an attachment's node is its
// host's VTEP for its whole life (ERI §7.6): a restart with another
// --vtep-address is refused while attachments exist, and allowed once
// they are gone.
func TestAnotherVTEPIsRefusedWhileAttached(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	_, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	n.Close()
	other := Config{VTEP: netip.MustParseAddr("192.0.2.9"), StateDir: dir, Dataplane: dp, DHCP: (&fakeDHCP{running: map[string]dhcpd.Lease{}}).serve}
	if _, err := New(other); err == nil {
		t.Fatal("a restart with another VTEP was accepted while an attachment holds the old one")
	}
	n, _ = newNode(t, dir, dp)
	_, err = n.Detach(context.Background(), &networknodev1alpha1.DetachRequest{AttachmentId: "att-1", Subject: subj, Epoch: 1})
	must(t, err)
	n.Close()
	if _, err := New(other); err != nil {
		t.Fatalf("a restart with another VTEP and no attachment: %v", err)
	}
}
