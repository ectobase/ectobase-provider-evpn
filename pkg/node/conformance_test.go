// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"

	"github.com/ectobase/ectobase-provider-evpn/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-evpn/internal/shorttmp"
	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// agent serves a Node on a fixed socket and restarts it as the binary
// restarts: a new Node on the same state directory, the kernel's devices
// and node.json kept.
type agent struct {
	mu   sync.Mutex
	cfg  Config
	sock string
	node *Node
	srv  *grpc.Server
	conn *grpc.ClientConn // the suite's
	boot int              // counts the host's boots
	kept sync.Map         // attachment id to *keptAttach
}

func (a *agent) start(t *testing.T) {
	t.Helper()
	n, err := New(a.cfg)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := ctlsock.Listen("unix://" + a.sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	n.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	a.node, a.srv = n, srv
}

func (a *agent) stop() {
	a.srv.Stop()
	a.node.Close()
}

// Restart is the conformance fixture's Restart. It returns once the suite's connection
// has seen that the old server is gone: a call before that would go to the old one, and
// fail (EOF).
func (a *agent) Restart(t *testing.T) { a.again(t, func() {}) }

// Reboot is the conformance fixture's: the agent starts in another boot, in which no
// device of it is left.
func (a *agent) Reboot(t *testing.T) {
	a.again(t, func() {
		dp := dataplane.Netlink{}
		taps, vnis, err := devices(dp)
		must(t, err)
		for _, tap := range taps {
			must(t, dp.DeleteTap(tap))
		}
		for _, vni := range vnis {
			must(t, dp.DeleteVNI(vni))
		}
		a.boot++
	})
}

// again stops the agent, and starts it again after meanwhile.
func (a *agent) again(t *testing.T, meanwhile func()) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stop()
	meanwhile()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for a.conn.GetState() == connectivity.Ready {
		if !a.conn.WaitForStateChange(ctx, connectivity.Ready) {
			t.Fatal("the connection to the stopped agent stays")
		}
	}
	a.start(t)
}

// keptAttach is an Attach under way to the agent.
type keptAttach struct{ arrived, release chan struct{} }

// HoldAttach is the conformance fixture's: it keeps the next Attach of attachment id
// between the computelet and the agent, so that it is as old as what the agent was
// told since, a restart or a reboot included.
func (a *agent) HoldAttach(_ *testing.T, id string) (<-chan struct{}, func()) {
	k := &keptAttach{make(chan struct{}), make(chan struct{})}
	a.kept.Store(id, k)
	return k.arrived, sync.OnceFunc(func() { close(k.release) })
}

// keep holds the Attach that HoldAttach named, and then gives it to the agent that
// serves by then.
func (a *agent) keep(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	attach, _ := req.(*networkpluginv1alpha1.AttachRequest)
	k, ok := a.kept.LoadAndDelete(attach.GetAttachmentId())
	if !ok {
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	close(k.(*keptAttach).arrived)
	<-k.(*keptAttach).release
	return invoke(ctx, method, req, reply, cc, opts...)
}

// LoseRecords is the conformance fixture's: a restart without node.json, and back is
// one with the file as it was. A VM has each tap open, else the agent's start would
// remove those it does not know.
func (a *agent) LoseRecords(t *testing.T) (back func()) {
	t.Helper()
	file := filepath.Join(a.cfg.StateDir, "node.json")
	was, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	taps, err := (dataplane.Netlink{}).Taps()
	must(t, err)
	for _, tap := range taps {
		newGuest(t, tap, "02:ec:00:00:00:01")
	}
	a.Restart(t)
	return func() {
		if err := os.WriteFile(file, was, 0o600); err != nil {
			t.Fatal(err)
		}
		a.Restart(t)
	}
}

// TestNetworkPluginConformance runs core's NetworkPlugin suite against the
// agent with the kernel's dataplane and real DHCP servers, in a user and
// network namespace, restarts included.
func TestNetworkPluginConformance(t *testing.T) {
	userns.Require(t)
	dir := shorttmp.Dir(t, "nn") // unix socket paths are short
	a := &agent{sock: filepath.Join(dir, "nn.sock")}
	a.cfg = Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dataplane.Netlink{}, TapQueues: 2, BootID: func() (string, error) { return fmt.Sprintf("boot-%d", a.boot), nil }}
	a.start(t)
	t.Cleanup(func() { a.mu.Lock(); defer a.mu.Unlock(); a.stop() })
	// WaitForReady: a call during a Restart waits for the new server.
	conn, err := socket.Dial("unix://"+a.sock, grpc.WithDefaultCallOptions(grpc.WaitForReady(true)), grpc.WithChainUnaryInterceptor(a.keep))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	a.conn = conn
	conformance.NetworkPlugin(t, conformance.NetworkPluginFixture{
		Dial: func(*testing.T) grpc.ClientConnInterface { return conn },
		NewContext: func(t *testing.T, s *corev1alpha1.NetworkSubject) []byte {
			h := sha256.Sum256([]byte(s.GetMachineId() + "/" + s.GetInterface()))
			return evpncontext.Context{
				Network: "net-1", VNI: 100 + uint32(h[0]%8), MAC: fmt.Sprintf("02:ec:%02x:%02x:%02x:%02x", h[1], h[2], h[3], h[4]),
				IP: fmt.Sprintf("10.%d.%d.%d", h[5], h[6], max(h[7], 2)), PrefixLen: 8, MTU: 1450,
			}.Encode()
		},
		AcceptedDeviceKinds:   []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
		UnsupportedDeviceKind: corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER,
		Restart:               a.Restart,
		Reboot:                a.Reboot,
		LoseRecords:           a.LoseRecords,
		HoldAttach:            a.HoldAttach,
		DeviceLeft: func(t *testing.T, id string) bool {
			taps, err := (dataplane.Netlink{}).Taps()
			must(t, err)
			return slices.Contains(taps, TapName(id))
		},
		CallTimeout: 30 * time.Second,
	})
	if taps, _ := (dataplane.Netlink{}).Taps(); len(taps) != 0 {
		t.Errorf("taps left after the suite: %v", taps)
	}
}
