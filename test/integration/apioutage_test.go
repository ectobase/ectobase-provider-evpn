// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/node"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// apiLink is a TCP proxy in front of central's API: down closes every connection
// and refuses new ones, as a stopped API server does.
type apiLink struct {
	addr, to string

	mu    sync.Mutex
	ln    net.Listener
	conns []net.Conn
}

func startAPILink(t *testing.T, cfg *rest.Config) (*apiLink, *rest.Config) {
	t.Helper()
	u, err := url.Parse(cfg.Host)
	must(t, err)
	l := &apiLink{to: u.Host, addr: "127.0.0.1:0"}
	l.up(t)
	t.Cleanup(l.down)
	through := rest.CopyConfig(cfg)
	u.Host = l.addr
	through.Host = u.String()
	return l, through
}

func (l *apiLink) up(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", l.addr)
	must(t, err)
	l.mu.Lock()
	l.ln, l.addr = ln, ln.Addr().String()
	l.mu.Unlock()
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", l.to)
			if err != nil {
				_ = in.Close()
				continue
			}
			l.mu.Lock()
			if l.ln != ln {
				l.mu.Unlock()
				_, _ = in.Close(), out.Close()
				return
			}
			l.conns = append(l.conns, in, out)
			l.mu.Unlock()
			for _, p := range [][2]net.Conn{{in, out}, {out, in}} {
				go func() { _, _ = io.Copy(p[0], p[1]); _, _ = p[0].Close(), p[1].Close() }()
			}
		}
	}()
}

func (l *apiLink) down() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ln != nil {
		_ = l.ln.Close()
	}
	l.ln = nil
	for _, c := range l.conns {
		_ = c.Close()
	}
	l.conns = nil
}

type noDHCP struct{}

func (noDHCP) Close() error { return nil }

// startAgent runs a host's agent, with one VM in vni, on the reflectors rrs.
func startAgent(t *testing.T, vni uint32, rrs []string) *dataplane.Fake {
	t.Helper()
	local, dp, vtep := bgptest.Loopback(t), dataplane.NewFake(), netip.MustParseAddr("192.0.2.200")
	sp := bgptest.Speaker(t, speaker.Config{RouterID: local, LocalAddress: local, RRs: rrs, HoldTime: 9, KeepaliveInterval: 3, ReceiveOnly: true})
	n, err := node.New(node.Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dp,
		DHCP: func(string, dhcpd.Lease, *slog.Logger) (io.Closer, error) { return noDHCP{}, nil }})
	must(t, err)
	t.Cleanup(n.Close)
	_, err = n.Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{
		AttachmentId: "a", Subject: &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Context:             evpncontext.Context{VNI: vni, MAC: "02:ec:00:00:00:77", IP: "10.10.0.200", PrefixLen: 24, MTU: 1450}.Encode(),
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
	})
	must(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	a := &node.Agent{Node: n, Fabric: sp, Dataplane: dp, VTEP: vtep}
	go func() { defer close(done); _ = a.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return dp
}

// Shorter times than an installation's, in the same order: the reflectors drop a
// lost leader's routes about 10 s after its API went.
const (
	outageLease   = 6 * time.Second // the leader stops 4 s after its last renewal
	outageRestart = 5               // seconds
	outageAway    = 20 * time.Second
)

// logBuffer keeps a replica's log.
type logBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) has(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Contains(l.b.String(), s)
}

// outage is a fabric of two reflectors, controller replicas and one host.
type outage struct {
	ns, health string
	locals     []string
	rrs        []string
	grants     []*runtimev1alpha1.NetworkAttachment
	// want are the host's entries, macs those of the grants.
	want map[string]string
	macs []string
	vni  uint32
	dp   *dataplane.Fake
}

func newOutage(t *testing.T, replicas int) *outage {
	t.Helper()
	o := &outage{ns: newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"}), want: map[string]string{},
		health: net.JoinHostPort("127.0.0.1", fmt.Sprint(bgptest.FreePort(t)))}
	for range replicas {
		o.locals = append(o.locals, bgptest.Loopback(t))
	}
	for range 2 {
		addr := net.JoinHostPort(bgptest.Loopback(t), fmt.Sprint(bgptest.FreePort(t)))
		bgptest.RRAt(t, 0, addr, o.locals...)
		o.rrs = append(o.rrs, addr)
	}
	must(t, central.Client.Create(t.Context(), &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: o.ns, Name: "blue"}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
	return o
}

// controller runs replica i, and starts it again when it ends, as Kubernetes does.
// Replica 0 serves its probes at o.health.
func (o *outage) controller(t *testing.T, i int, cfg *rest.Config) *logBuffer {
	t.Helper()
	log, dir := &logBuffer{}, t.TempDir()
	opts := controller.Options{
		Config: cfg, VNIs: controller.VNIRange{First: 1000, Last: 1099}, Namespace: o.ns, RuntimeEndpoint: "unix://" + dir + "/rt.sock",
		Speaker:       speaker.Config{RouterID: o.locals[i], LocalAddress: o.locals[i], RRs: o.rrs, GracefulRestartTime: outageRestart},
		LeaseDuration: outageLease, ResyncInterval: time.Second, Log: slog.New(slog.NewTextHandler(log, nil)),
	}
	if i == 0 {
		opts.HealthProbeBindAddress = o.health
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			_, _ = fmt.Fprintf(log, "ended: %v\n", controller.Run(ctx, opts))
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		if t.Failed() {
			t.Logf("replica %d:\n%s", i, log.b.String())
		}
	})
	return log
}

// add gives the fabric another VM.
func (o *outage) add(t *testing.T, name string) {
	t.Helper()
	na := grant(t, o.ns, name, 1, runtimev1alpha1.GrantModeActive)
	o.grants = append(o.grants, na)
	x := readyContext(t, na)
	bind(t, na, "192.0.2.1", x.MAC)
	o.want[x.MAC], o.vni, o.macs = "192.0.2.1", x.VNI, append(o.macs, x.MAC)
}

func (o *outage) have() map[string]string {
	f, _ := o.dp.ReadFDB(o.vni)
	return f.Unicast
}

// reaches waits until the host has every entry, and no other.
func (o *outage) reaches(t *testing.T) {
	t.Helper()
	eventually(t, "every entry", func() bool { return maps.Equal(o.have(), o.want) })
}

// keepsUntil waits for done, while the host must have every entry all the time.
func (o *outage) keepsUntil(t *testing.T, what string, within time.Duration, done func() bool) {
	t.Helper()
	for start := time.Now(); !done(); time.Sleep(20 * time.Millisecond) {
		have := o.have()
		for mac, node := range o.want {
			if have[mac] != node {
				t.Fatalf("%v into waiting for %s the host has %v, want %v", time.Since(start), what, have, o.want)
			}
		}
		if time.Since(start) > within {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// TestAnAPIOutage: the API server with the leader-election Lease is away for much
// longer than the Lease and the graceful-restart time, while every reflector, host
// and controller process is healthy. The hosts lose no entry, and once the API is
// back the fabric changes again: with one replica, the frozen leader leads again.
func TestAnAPIOutage(t *testing.T) {
	for _, replicas := range []int{1, 2} {
		t.Run(fmt.Sprintf("replicas=%d", replicas), func(t *testing.T) {
			o := newOutage(t, replicas)
			api, cfg := startAPILink(t, provider)
			first := o.controller(t, 0, cfg)
			for i := range 5 {
				o.add(t, fmt.Sprintf("out%d-%d", replicas, i))
			}
			logs := []*logBuffer{first}
			for i := 1; i < replicas; i++ {
				logs = append(logs, o.controller(t, i, cfg))
			}
			o.dp = startAgent(t, o.vni, o.rrs)
			o.reaches(t)

			gone := time.Now()
			api.down()
			o.keepsUntil(t, "the end of the outage", 2*outageAway, func() bool {
				res, err := http.Get("http://" + o.health + "/healthz")
				must(t, err)
				_ = res.Body.Close()
				if res.StatusCode != http.StatusOK {
					t.Fatalf("/healthz: %s: the kubelet restarts the leader", res.Status)
				}
				return time.Since(gone) > outageAway
			})
			if !first.has("reason=Frozen") {
				t.Fatal("the leader did not freeze")
			}
			api.up(t)
			back := time.Now()
			o.keepsUntil(t, "a leader", 60*time.Second, func() bool {
				for _, l := range logs {
					if l.has("leaderToken=2") {
						return true
					}
				}
				return false
			})
			// Longer than anything of the frozen leader stays at a reflector.
			led := time.Now()
			t.Logf("a leader %v after the API is back", led.Sub(back))
			o.keepsUntil(t, "the old copies' end", time.Minute, func() bool { return time.Since(led) > (outageRestart+3)*time.Second })
			o.add(t, fmt.Sprintf("out%d-new", replicas))
			o.reaches(t)
			releaseGrants(t, o.ns, o.grants)
		})
	}
}

// TestATakeoverFromAFrozenLeader: only the leader is cut off from the API server.
// It freezes, another replica takes over and fences a VM. While the frozen one's
// routes are at the reflectors, the Fence is not enforced; the frozen one sees the
// new leader's routes and lets go. The other VMs' entries stay throughout.
func TestATakeoverFromAFrozenLeader(t *testing.T) {
	o := newOutage(t, 2)
	api, cfg := startAPILink(t, provider)
	old := o.controller(t, 0, cfg)
	for i := range 3 {
		o.add(t, fmt.Sprintf("over-%d", i))
	}
	o.dp = startAgent(t, o.vni, o.rrs)
	o.reaches(t)
	next := o.controller(t, 1, provider)

	api.down()
	o.keepsUntil(t, "the takeover", 60*time.Second, func() bool { return next.has("leaderToken=2") })
	if !old.has("reason=Frozen") || old.has("ended:") {
		t.Fatal("the old leader is not frozen while the new one takes over")
	}
	fenced := o.macs[0]
	delete(o.want, fenced)
	f := createFence(t, o.ns, "over-0", 1, runtimev1alpha1.FenceReasonHostLost, "192.0.2.1")
	started := time.Now()
	o.keepsUntil(t, "the Fence", 60*time.Second, func() bool {
		must(t, central.Client.Get(t.Context(), client.ObjectKeyFromObject(f), f))
		e := runtimev1alpha1.EnforcerStatus(f, "evpn.ectobase.dev")
		return e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced
	})
	if !old.has("a route reflector has the routes of another controller") {
		t.Fatal("the Fence was enforced before the frozen leader let go")
	}
	t.Logf("the Fence was enforced after %v", time.Since(started))
	for deadline := time.Now().Add(2 * time.Second); o.have()[fenced] != ""; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("2 s after the Fence was enforced the host still has the fenced VM's entry")
		}
	}
	end := time.Now()
	o.keepsUntil(t, "the old copies' end", time.Minute, func() bool { return time.Since(end) > (outageRestart+3)*time.Second })
	o.reaches(t)
	releaseGrants(t, o.ns, o.grants)
}
