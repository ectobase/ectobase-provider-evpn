// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

var vtep = netip.MustParseAddr("192.0.2.1")

// fakeDHCP records the DHCP servers running.
type fakeDHCP struct {
	mu      sync.Mutex
	running map[string]dhcpd.Lease
	servers map[string]*fakeServer
}

// fakeServer is a DHCP server of fakeDHCP; kill makes it die.
type fakeServer struct {
	f    *fakeDHCP
	tap  string
	done chan struct{}
	once sync.Once
}

func (s *fakeServer) Done() <-chan struct{} { return s.done }

func (s *fakeServer) kill() {
	s.once.Do(func() {
		s.f.mu.Lock()
		defer s.f.mu.Unlock()
		if s.f.servers[s.tap] == s {
			delete(s.f.running, s.tap)
		}
		close(s.done)
	})
}

func (s *fakeServer) Close() error { s.kill(); return nil }

func (f *fakeDHCP) serve(tap string, l dhcpd.Lease, _ *slog.Logger) (io.Closer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.servers == nil {
		f.servers = map[string]*fakeServer{}
	}
	s := &fakeServer{f: f, tap: tap, done: make(chan struct{})}
	f.running[tap], f.servers[tap] = l, s
	return s, nil
}

// server returns the server running on tap.
func (f *fakeDHCP) server(tap string) *fakeServer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.servers[tap]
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
	gctx  = evpncontext.Context{Network: "net-1", VNI: 7, MAC: "02:ec:00:00:00:01", IP: "10.1.0.5", PrefixLen: 24, MTU: 1450}
	tapOK = []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER, corev1alpha1.DeviceKind_DEVICE_KIND_TAP}
)

func attachReq(id string, epoch int64, mode corev1alpha1.GrantMode) *networkpluginv1alpha1.AttachRequest {
	return &networkpluginv1alpha1.AttachRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: mode, Context: gctx.Encode(), AcceptedDeviceKinds: tapOK}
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
	want := &networkpluginv1alpha1.AttachResponse{
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: TapName("att-1"), Queues: 2}}},
		Mac:    gctx.MAC, Mtu: 1450, Binding: []byte(`{"vtep":"192.0.2.1","mac":"02:ec:00:00:00:01"}`),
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
	withMAC(other, "02:ec:00:00:00:99")
	if _, err := n.Attach(context.Background(), other); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Attach with another context: %v, want CONFLICT", err)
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
	_, err = n.Promote(context.Background(), &networkpluginv1alpha1.PromoteRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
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
	_, err = n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "att-1", Subject: subj, Epoch: 1})
	must(t, err)
	if taps, _ := dp.Taps(); !reflect.DeepEqual(taps, []string{TapName("att-2")}) {
		t.Fatalf("taps after one Detach: %v", taps)
	}
	if vnis, _ := dp.VNIs(); len(vnis) != 1 {
		t.Fatalf("VNI devices gone with an attachment left: %v", vnis)
	}
	_, err = n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
	must(t, err)
	if vnis, _ := dp.VNIs(); len(vnis) != 0 || len(d.taps()) != 0 {
		t.Fatalf("after the last Detach: VNIs %v, DHCP on %v", vnis, d.taps())
	}
	_, err = n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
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

// TestTheBindingStaysTheSame: every Attach of an attachment answers the
// binding of the first, byte by byte: a retry, one after a restart, and one
// after it was promoted and another attachment came and went.
func TestTheBindingStaysTheSame(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	req := attachReq("att-2", 2, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET)
	first, err := n.Attach(context.Background(), req)
	must(t, err)
	if b, err := evpncontext.DecodeBinding(first.GetBinding()); err != nil || b != (evpncontext.Binding{VTEP: vtep, MAC: gctx.MAC}) {
		t.Fatalf("binding %+v, %v", b, err)
	}
	same := func(when string) {
		t.Helper()
		again, err := n.Attach(context.Background(), req)
		if err != nil || !bytes.Equal(again.GetBinding(), first.GetBinding()) {
			t.Fatalf("Attach %s: binding %q, %v, want %q", when, again.GetBinding(), err, first.GetBinding())
		}
	}
	same("repeated")
	n.Close()
	n, _ = newNode(t, dir, dp)
	same("after a restart")
	other := attachReq("other", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)
	other.Subject = &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	withMAC(other, "02:ec:00:00:00:99")
	_, err = n.Attach(context.Background(), other)
	must(t, err)
	_, err = n.Promote(context.Background(), &networkpluginv1alpha1.PromoteRequest{AttachmentId: "att-2", Subject: subj, Epoch: 2})
	must(t, err)
	_, err = n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "other", Subject: other.Subject, Epoch: 1})
	must(t, err)
	n.Close()
	n, _ = newNode(t, dir, dp)
	same("after its promotion and a restart")
}

// TestADelayedAttachStaysRefused: a Detach that overtook its Attach wins,
// also for a subject the agent never saw, and after a restart (the
// safe-retry capability).
func TestADelayedAttachStaysRefused(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	_, err := n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "att-1", Subject: subj, Epoch: 1})
	must(t, err)
	for _, when := range []string{"at once", "after a restart"} {
		if _, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE)); err == nil {
			t.Fatalf("an Attach its Detach overtook was accepted %s", when)
		}
		n.Close()
		n, _ = newNode(t, dir, dp)
	}
	if taps, _ := dp.Taps(); len(taps) != 0 {
		t.Fatalf("taps %v", taps)
	}
	_, err = n.Attach(context.Background(), attachReq("att-1b", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
}

// TestAnotherVTEPIsRefusedWhileAttached: an attachment's binding has its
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
	_, err = n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "att-1", Subject: subj, Epoch: 1})
	must(t, err)
	n.Close()
	if _, err := New(other); err != nil {
		t.Fatalf("a restart with another VTEP and no attachment: %v", err)
	}
}

// attachVNI is an ACTIVE Attach of machine's eth0 on VNI vni.
func attachVNI(id string, vni uint32, machine string) *networkpluginv1alpha1.AttachRequest {
	c := gctx
	c.VNI = vni
	c.MAC = fmt.Sprintf("02:ec:00:00:%02x:01", vni)
	return &networkpluginv1alpha1.AttachRequest{AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"}, Epoch: 1,
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Context: c.Encode(), AcceptedDeviceKinds: tapOK}
}

// withMAC gives req's context another MAC.
func withMAC(req *networkpluginv1alpha1.AttachRequest, mac string) {
	c, err := evpncontext.Decode(req.GetContext())
	if err != nil {
		panic(err)
	}
	c.MAC = mac
	req.Context = c.Encode()
}

// failOn makes the Fake fail the calls named, until cleared.
func failOn(dp *dataplane.Fake, calls ...string) {
	dp.Fail = func(call string) error {
		if slices.Contains(calls, call) {
			return errors.New("injected: " + call)
		}
		return nil
	}
}

// TestNewReadoptsWhatItCan: a restart where one attachment cannot be
// plumbed starts anyway, with every other attachment plumbed; Repair
// plumbs the broken one once it can.
func TestNewReadoptsWhatItCan(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	for _, v := range []uint32{7, 8} {
		_, err := n.Attach(context.Background(), attachVNI(fmt.Sprintf("a%d", v), v, fmt.Sprintf("m%d", v)))
		must(t, err)
	}
	n.Close()
	must(t, dp.DeleteTap(TapName("a7")))
	failOn(dp, "EnsureVNI 7")
	n, d := newNode(t, dir, dp)
	if got := d.taps(); !reflect.DeepEqual(got, []string{TapName("a8")}) {
		t.Fatalf("after a restart with VNI 7 broken, DHCP on %v; want only a8's", got)
	}
	if err := n.Repair(); err == nil {
		t.Fatal("Repair succeeded while VNI 7 is broken")
	}
	dp.Fail = nil
	must(t, n.Repair())
	if taps, _ := dp.Taps(); len(taps) != 2 || len(d.taps()) != 2 {
		t.Fatalf("after the repair: taps %v, DHCP on %v", taps, d.taps())
	}
}

// TestDetachRetriesTheDeletion: a Detach whose tap could not be deleted
// keeps the attachment, and its retry deletes the tap.
func TestDetachRetriesTheDeletion(t *testing.T) {
	dp := dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	_, err := n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	req := &networkpluginv1alpha1.DetachRequest{AttachmentId: "a7", Subject: &corev1alpha1.NetworkSubject{MachineId: "m7", Interface: "eth0"}, Epoch: 1}
	failOn(dp, "DeleteTap "+TapName("a7"))
	if _, err := n.Detach(context.Background(), req); err == nil {
		t.Fatal("the injected failure did not fail Detach")
	}
	dp.Fail = nil
	_, err = n.Detach(context.Background(), req)
	must(t, err)
	if taps, _ := dp.Taps(); len(taps) != 0 {
		t.Fatalf("the retried Detach left the tap: %v", taps)
	}
	if vnis, _ := dp.VNIs(); len(vnis) != 0 {
		t.Fatalf("the retried Detach left the VNI: %v", vnis)
	}
}

// TestADeadDHCPServerIsRestarted: a DHCP server that died is started
// again by the next Attach of its attachment or by Repair.
func TestADeadDHCPServerIsRestarted(t *testing.T) {
	n, d := newNode(t, t.TempDir(), dataplane.NewFake())
	_, err := n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	d.server(TapName("a7")).kill()
	_, err = n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	if got := d.taps(); len(got) != 1 {
		t.Fatal("the dead DHCP server was not started again by Attach")
	}
	d.server(TapName("a7")).kill()
	must(t, n.Repair())
	if got := d.taps(); len(got) != 1 {
		t.Fatal("the dead DHCP server was not started again by Repair")
	}
}

// TestUnchangedStateIsNotWritten: a verb that changes nothing (a repeated
// Attach or Promote) does not write node.json.
func TestUnchangedStateIsNotWritten(t *testing.T) {
	dir := t.TempDir()
	n, _ := newNode(t, dir, dataplane.NewFake())
	_, err := n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	before, err := os.Stat(filepath.Join(dir, "node.json"))
	must(t, err)
	_, err = n.Attach(context.Background(), attachReq("att-1", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
	must(t, err)
	_, err = n.Promote(context.Background(), &networkpluginv1alpha1.PromoteRequest{AttachmentId: "att-1", Subject: subj, Epoch: 1})
	must(t, err)
	after, err := os.Stat(filepath.Join(dir, "node.json"))
	must(t, err)
	if !os.SameFile(before, after) {
		t.Fatal("a verb that changed nothing wrote node.json")
	}
}

// TestTapNameCollisionIsAConflict: an attachment whose tap name another
// attachment holds (two ids of one hash) is refused, not attached on that
// tap.
func TestTapNameCollisionIsAConflict(t *testing.T) {
	dir := t.TempDir()
	n, _ := newNode(t, dir, dataplane.NewFake())
	_, err := n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	n.Close()
	st, err := loadState(dir)
	must(t, err)
	a := st.Attachments["a7"]
	a.Tap = TapName("a8") // forged: a7's id hashed to a8's tap name
	st.Attachments["a7"] = a
	must(t, st.save(dir))
	n, _ = newNode(t, dir, dataplane.NewFake())
	req := attachVNI("a8", 7, "m8")
	withMAC(req, "02:ec:00:00:08:01") // not a7's: the tap name alone conflicts
	if _, err := n.Attach(context.Background(), req); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("an attachment whose tap name another holds: %v, want CONFLICT", err)
	}
}

// TestAttachRefusesAMACAnotherSubjectUsesHere: two subjects' local
// attachments never share a MAC on one VNI (one bridge would hold one
// static entry for both taps); the second Attach is CONFLICT. The same
// MAC in uppercase is the same MAC. Another VNI, the same subject (a
// second attachment of a migration), or once the first is detached, it is
// free.
func TestAttachRefusesAMACAnotherSubjectUsesHere(t *testing.T) {
	n, _ := newNode(t, t.TempDir(), dataplane.NewFake())
	_, err := n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	other := attachVNI("o7", 7, "m8")
	if _, err := n.Attach(context.Background(), other); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Attach of a MAC another subject uses on the VNI: %v, want CONFLICT", err)
	}
	upper := attachVNI("u7", 7, "m9")
	withMAC(upper, "02:EC:00:00:07:01")
	if _, err := n.Attach(context.Background(), upper); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Attach of the MAC in uppercase: %v, want CONFLICT", err)
	}
	if vnis := slices.Collect(maps.Keys(n.Locals())); !reflect.DeepEqual(vnis, []uint32{7}) || len(n.Locals()[7]) != 1 {
		t.Fatalf("the refused attachments were plumbed: %v", n.Locals())
	}
	elsewhere := attachVNI("o8", 8, "m10")
	withMAC(elsewhere, "02:ec:00:00:07:01")
	_, err = n.Attach(context.Background(), elsewhere)
	must(t, err)
	same := attachVNI("a7-target", 7, "m7")
	same.Epoch, same.Mode = 2, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	_, err = n.Attach(context.Background(), same)
	must(t, err)
	for _, id := range []string{"a7", "a7-target"} {
		_, err = n.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: id, Subject: subj7, Epoch: 1})
		must(t, err)
	}
	_, err = n.Attach(context.Background(), other)
	must(t, err)
}

var subj7 = &corev1alpha1.NetworkSubject{MachineId: "m7", Interface: "eth0"}

// TestTheSweepLeavesATapInUse (final review m6): a tap of no attachment
// that a VM still has open (a queue attached) is left, with its VNI's
// devices, and logged as an error: deleting it would cut a running guest
// off.
func TestTheSweepLeavesATapInUse(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	must(t, dp.EnsureVNI(8, "", vtep, 1450))
	busy := dataplane.Tap{Name: "ectobusy00000", VNI: 8, MTU: 1450, Queues: 1, Guard: dataplane.Guard{
		MAC: net.HardwareAddr{2, 0xec, 0, 0, 0, 0x98}, IP: netip.MustParseAddr("10.1.0.98"), ServerMAC: ServerMAC(8), ServerIP: netip.MustParseAddr("10.1.0.1"),
	}}
	must(t, dp.EnsureTap(busy))
	dp.SetInUse(busy.Name, true)
	var logs bytes.Buffer
	n, err := New(Config{VTEP: vtep, StateDir: dir, Dataplane: dp, DHCP: (&fakeDHCP{running: map[string]dhcpd.Lease{}}).serve,
		Log: slog.New(slog.NewTextHandler(&logs, nil))})
	must(t, err)
	t.Cleanup(n.Close)
	if taps, _ := dp.Taps(); !slices.Contains(taps, busy.Name) {
		t.Fatalf("taps %v: the sweep deleted a tap in use", taps)
	}
	if vnis, _ := dp.VNIs(); !slices.Contains(vnis, 8) {
		t.Fatalf("VNIs %v: the sweep deleted the devices of a tap in use", vnis)
	}
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), busy.Name) {
		t.Fatalf("no error logged for the tap in use:\n%s", logs.String())
	}
	dp.SetInUse(busy.Name, false)
	n.Close()
	newNode(t, dir, dp)
	if taps, _ := dp.Taps(); slices.Contains(taps, busy.Name) {
		t.Fatalf("taps %v: a tap no longer in use stays", taps)
	}
}

func TestIdentityNamesThePluginItsFabricAndTAP(t *testing.T) {
	if AttributeFabric != evpnv1alpha1.LabelFabric {
		t.Fatalf("AttributeFabric = %q, want the cells' label %q", AttributeFabric, evpnv1alpha1.LabelFabric)
	}
	n, _ := newNode(t, t.TempDir(), dataplane.NewFake())
	info, err := n.identity.GetInfo(context.Background(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	p, err := capability.ParsePlugin(info)
	if err != nil {
		t.Fatalf("the node's Identity does not parse as a network plugin: %v", err)
	}
	if p.Name != "evpn.ectobase.dev" || !slices.Equal(p.DeviceKinds, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}) {
		t.Fatalf("plugin %+v", p)
	}
	if !capability.SafeRetries(info.GetCapabilities(), capability.SafeRetryAttach) {
		t.Fatalf("capabilities %v: Attach is safe to retry", info.GetCapabilities())
	}
	if v := p.Attributes[evpnv1alpha1.LabelFabric]; v.String == nil || *v.String != "default" {
		t.Fatalf("fabric attribute %+v, want the configured fabric (default)", v)
	}
}

func TestIdentityAdvertisesTheConfiguredFabric(t *testing.T) {
	n, err := New(Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dataplane.NewFake(), Fabric: "blue"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	info, err := n.identity.GetInfo(context.Background(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := info.GetCapabilities()[AttributeFabric]; got != "blue" {
		t.Fatalf("fabric %q, want blue", got)
	}
	// A fabric is advertised as a string attribute: a typed prefix would
	// make it an int, bool or version.
	for _, bad := range []string{"int:1", "bool:true", strings.Repeat("f", capability.MaxValueLength+1)} {
		if _, err := New(Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dataplane.NewFake(), Fabric: bad}); err == nil {
			t.Fatalf("fabric %q accepted", bad)
		}
	}
}
