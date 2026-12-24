// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/netip"
	"os/exec"
	"reflect"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/node"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// The rule these tests check: an agent removes an entry only if a reflector that
// knows the fabric says that the route is gone. Whatever is away or comes back
// meanwhile, a host keeps the last state it knew.

const vni = 7

// entries is how many MACs the fabric has: so many that the routes do not arrive,
// nor go stale, in one moment.
const entries = 2000

func mac(i int) string { return fmt.Sprintf("02:ec:00:01:%02x:%02x", i>>8, i&255) }

// macAt is the route of MAC i at node.
func macAt(i int, node string, epoch uint32) routes.Route {
	return routes.Route{Kind: routes.MACIP, VNI: vni, Node: node, MAC: mac(i), IP: fmt.Sprintf("10.1.%d.%d", 1+i>>8, i&255), LocalPref: routes.PrefActive, Epoch: epoch}
}

// everyMAC is every MAC at one node.
func everyMAC() (rs []routes.Route) {
	for i := range entries {
		rs = append(rs, macAt(i, "192.0.2.1", 1))
	}
	return rs
}

// remembering is a dataplane that remembers the remote MACs that were removed.
type remembering struct {
	*dataplane.Fake
	mu      sync.Mutex
	removed map[string]bool
}

func (d *remembering) WriteFDB(vni uint32, have, want dataplane.FDB) error {
	d.mu.Lock()
	for m := range have.Unicast {
		if want.Unicast[m] == "" {
			d.removed[m] = true
		}
	}
	d.mu.Unlock()
	return d.Fake.WriteFDB(vni, have, want)
}

type noDHCP struct{}

func (noDHCP) Close() error { return nil }

// host is a host of the fabric: the agent with its speaker, and one VM.
type host struct {
	dp *remembering
	sp *speaker.Speaker
}

// startHost starts a host that follows the reflectors at rrs and reconciles at
// least every interval.
func startHost(t *testing.T, interval time.Duration, rrs ...string) *host {
	t.Helper()
	local := bgptest.Loopback(t)
	h := &host{dp: &remembering{Fake: dataplane.NewFake(), removed: map[string]bool{}}}
	h.sp = bgptest.Speaker(t, speaker.Config{RouterID: local, LocalAddress: local, RRs: rrs, HoldTime: 9, KeepaliveInterval: 3, ReceiveOnly: true})
	vtep := netip.MustParseAddr("192.0.2.200")
	n, err := node.New(node.Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: h.dp,
		DHCP: func(string, dhcpd.Lease, *slog.Logger) (io.Closer, error) { return noDHCP{}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	if _, err := n.Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{
		AttachmentId: "a", Subject: &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Context:             evpncontext.Context{VNI: vni, MAC: "02:ec:00:00:00:77", IP: "10.1.0.5", PrefixLen: 16, MTU: 1450}.Encode(),
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	a := &node.Agent{Node: n, Fabric: h.sp, Dataplane: h.dp, VTEP: vtep, Interval: interval}
	go func() { defer close(done); _ = a.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return h
}

// wait waits until the host is synced, or not.
func (h *host) wait(t *testing.T, synced bool) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if got, err := h.sp.Synced(t.Context()); err == nil && got == synced {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the host was not synced=%v within 60 s", synced)
		}
	}
}

// reaches waits until the host is synced and has exactly the entries of rs.
func (h *host) reaches(t *testing.T, rs []routes.Route) {
	t.Helper()
	want := map[string]string{}
	for _, r := range rs {
		want[r.MAC] = r.Node
	}
	h.wait(t, true)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		got, err := h.dp.ReadFDB(vni)
		if err == nil && maps.Equal(got.Unicast, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the host has %d entries (%v), want the fabric's %d", len(got.Unicast), err, len(want))
		}
	}
}

// removed returns the MACs whose entries the host removed so far.
func (h *host) removed() []string {
	h.dp.mu.Lock()
	defer h.dp.mu.Unlock()
	return slices.Sorted(maps.Keys(h.dp.removed))
}

// keptAll fails the test if the host ever removed an entry.
func (h *host) keptAll(t *testing.T, when string) {
	t.Helper()
	if got := h.removed(); len(got) > 0 {
		t.Fatalf("%s the host removed %d of %d entries, whose routes nobody withdrew", when, len(got), entries)
	}
}

// startController starts a leader's speaker as the controller does, with rs.
func startController(t *testing.T, local string, rrs []string, rs []routes.Route) *speaker.Speaker {
	t.Helper()
	return bgptest.Speaker(t, speaker.Config{RouterID: local, LocalAddress: local, RRs: rrs, HoldTime: 9, KeepaliveInterval: 3,
		GracefulRestartTime: 30, Restarting: true, OriginateOnly: true}, routes.Fabric(rs)...)
}

// stopRR ends a reflector as Kubernetes does.
func stopRR(t *testing.T, rr *exec.Cmd) {
	t.Helper()
	if err := rr.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	_ = rr.Wait()
}

// TestTheEndOfASessionRemovesNoEntry: a host that reads the routes just when its
// only reflector goes. They become stale one by one while the session still counts
// as synced, and none of them is gone.
func TestTheEndOfASessionRemovesNoEntry(t *testing.T) {
	t.Parallel()
	port, local := bgptest.FreePort(t), bgptest.Loopback(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	rr := startRR(t, port, local)
	startController(t, local, []string{addr}, everyMAC())
	h := startHost(t, time.Millisecond, addr)
	h.reaches(t, everyMAC())
	for i := range 6 {
		stopRR(t, rr)
		h.wait(t, false)
		time.Sleep(100 * time.Millisecond)
		h.keptAll(t, fmt.Sprintf("when the reflector went for the %d. time", i+1))
		rr = startRR(t, port, local)
		h.reaches(t, everyMAC())
	}
	h.keptAll(t, "when the reflector was back")
}

// TestAViewIsWholeOrFails: the same for the speaker alone: a synced view has every
// route, or it fails, at whatever moment of the session's end it is asked for.
func TestAViewIsWholeOrFails(t *testing.T) {
	t.Parallel()
	port, local, hostAddr := bgptest.FreePort(t), bgptest.Loopback(t), bgptest.Loopback(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	rr := startRR(t, port, local)
	startController(t, local, []string{addr}, everyMAC())
	sp := bgptest.Speaker(t, speaker.Config{RouterID: hostAddr, LocalAddress: hostAddr, RRs: []string{addr}, HoldTime: 9, KeepaliveInterval: 3, ReceiveOnly: true})
	want := routes.Fabric(everyMAC())
	for range 6 {
		for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if rs, synced, err := sp.View(t.Context()); err == nil && synced && reflect.DeepEqual(rs, want) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("no whole view within 60 s")
			}
		}
		if err := rr.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(20 * time.Second); ; {
			rs, synced, err := sp.View(t.Context())
			if err == nil && synced && !reflect.DeepEqual(rs, want) {
				t.Fatalf("a synced view has %d routes of %d", len(rs), len(want))
			}
			if err == nil && !synced {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the session never ended")
			}
		}
		_ = rr.Wait()
		rr = startRR(t, port, local)
	}
}
