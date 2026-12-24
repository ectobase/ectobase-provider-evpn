// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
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
func (a *agent) Restart(t *testing.T) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stop()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for a.conn.GetState() == connectivity.Ready {
		if !a.conn.WaitForStateChange(ctx, connectivity.Ready) {
			t.Fatal("the connection to the stopped agent stays")
		}
	}
	a.start(t)
}

// TestNetworkPluginConformance runs core's NetworkPlugin suite against the
// agent with the kernel's dataplane and real DHCP servers, in a user and
// network namespace, restarts included.
func TestNetworkPluginConformance(t *testing.T) {
	userns.Require(t)
	dir := shorttmp.Dir(t, "nn") // unix socket paths are short
	a := &agent{cfg: Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dataplane.Netlink{}}, sock: filepath.Join(dir, "nn.sock")}
	a.start(t)
	t.Cleanup(func() { a.mu.Lock(); defer a.mu.Unlock(); a.stop() })
	// WaitForReady: a call during a Restart waits for the new server.
	conn, err := socket.Dial("unix://"+a.sock, grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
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
				VNI: 100 + uint32(h[0]%8), MAC: fmt.Sprintf("02:ec:%02x:%02x:%02x:%02x", h[1], h[2], h[3], h[4]),
				IP: fmt.Sprintf("10.%d.%d.%d", h[5], h[6], max(h[7], 2)), PrefixLen: 8, MTU: 1450,
			}.Encode()
		},
		AcceptedDeviceKinds:   []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
		UnsupportedDeviceKind: corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER,
		Restart:               a.Restart,
		CallTimeout:           30 * time.Second,
	})
	if taps, _ := (dataplane.Netlink{}).Taps(); len(taps) != 0 {
		t.Errorf("taps left after the suite: %v", taps)
	}
}
