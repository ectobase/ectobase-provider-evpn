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
	"net/netip"
	"net/url"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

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

// TestAnAPIOutage states a known gap (docs/operations.md, Known gaps): the API with
// the leader-election Lease is away for 65 s, while every reflector, host and
// controller process is healthy, and the hosts lose every entry until it is back.
// With a second replica too: no one can take the Lease. Once a change closes the
// gap, turn the test around: the host must keep every entry throughout.
func TestAnAPIOutage(t *testing.T) {
	const away = 65 * time.Second
	for _, replicas := range []int{1, 2} {
		t.Run(fmt.Sprintf("replicas=%d", replicas), func(t *testing.T) {
			ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
			api, cfg := startAPILink(t, provider)
			var locals, rrs []string
			for range replicas {
				locals = append(locals, bgptest.Loopback(t))
			}
			for range 2 {
				addr := net.JoinHostPort(bgptest.Loopback(t), fmt.Sprint(bgptest.FreePort(t)))
				bgptest.RRAt(t, 0, addr, locals...)
				rrs = append(rrs, addr)
			}
			start := time.Now()
			var mu sync.Mutex
			say := func(format string, args ...any) {
				mu.Lock()
				defer mu.Unlock()
				t.Logf("%7.1f s  %s", time.Since(start).Seconds(), fmt.Sprintf(format, args...))
			}
			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			t.Cleanup(func() { cancel(); wg.Wait() })
			for i, local := range locals {
				wg.Go(func() {
					for ctx.Err() == nil { // Kubernetes starts it again
						began := time.Now()
						err := controller.Run(ctx, controller.Options{
							Config: cfg, VNIs: controller.VNIRange{First: 1000, Last: 1099}, Namespace: ns,
							RuntimeEndpoint: "unix://" + t.TempDir() + "/rt.sock",
							Speaker:         speaker.Config{RouterID: local, LocalAddress: local, RRs: rrs},
						})
						if ctx.Err() == nil && time.Since(began) > 3*time.Second {
							say("replica %d exits: %.150v", i, err)
						}
						select {
						case <-ctx.Done():
						case <-time.After(time.Second):
						}
					}
				})
			}

			c := central.Client
			must(t, c.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "blue"}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
			want, vni := map[string]string{}, uint32(0)
			var grants []*runtimev1alpha1.NetworkAttachment
			for i := range 5 {
				na := grant(t, ns, fmt.Sprintf("out%d-%d", replicas, i), 1, runtimev1alpha1.GrantModeActive)
				grants = append(grants, na)
				x := readyContext(t, na)
				bind(t, na, "192.0.2.1", x.MAC)
				want[x.MAC], vni = "192.0.2.1", x.VNI
			}
			dp := startAgent(t, vni, rrs)
			have := func() map[string]string { f, _ := dp.ReadFDB(vni); return f.Unicast }
			defer func() {
				if t.Failed() {
					t.Logf("the host has %v, want %v", have(), want)
				}
			}()
			eventually(t, "every entry", func() bool { return maps.Equal(have(), want) })
			time.Sleep(12 * time.Second) // a Lease renewal and a repair

			mu.Lock()
			start = time.Now()
			mu.Unlock()
			say("the API goes; the host has %d entries", len(have()))
			api.down()
			watch := func(until time.Duration, done func(int) bool) {
				last := len(want)
				for time.Since(start) < until {
					if n := len(have()); n != last {
						say("the host has %d of %d entries", n, len(want))
						last = n
					}
					if done(last) {
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			watch(away, func(int) bool { return false })
			lost := len(have()) == 0
			say("the API is back")
			api.up(t)
			watch(away+90*time.Second, func(int) bool { return maps.Equal(have(), want) })
			if !maps.Equal(have(), want) {
				t.Fatalf("the host has %v, want %v", have(), want)
			}
			if !lost {
				t.Fatal("the host kept entries: is the known gap closed? Then this test and docs/operations.md must say so")
			}
			releaseGrants(t, ns, grants)
		})
	}
}
