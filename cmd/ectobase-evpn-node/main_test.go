// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/shorttmp"
	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/node"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

func TestMain(m *testing.M) { os.Exit(userns.Main(m)) }

func writePassword(t *testing.T, pw string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(p, []byte(pw+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestFlags(t *testing.T) {
	c, err := parseFlags([]string{"--vtep-address=192.168.1.11", "--rr=192.168.1.1", "--rr=192.168.1.2:1179", "--tap-queues=2"})
	if err != nil {
		t.Fatal(err)
	}
	if c.node.VTEP.String() != "192.168.1.11" || c.speaker.RouterID != "192.168.1.11" || c.speaker.LocalAddress != "192.168.1.11" ||
		!reflect.DeepEqual([]string(c.speaker.RRs), []string{"192.168.1.1", "192.168.1.2:1179"}) || c.node.TapQueues != 2 ||
		c.endpoint != defaultEndpoint || c.node.StateDir != defaultStateDir || c.speaker.ASN != 65000 ||
		c.speaker.GracefulRestartTime != rr.DefaultGracefulRestartTime || c.speaker.Password != "" || c.speaker.TTLSecurityHops != 0 ||
		c.dataplane.SysctlDir != dataplane.DefaultSysctlDir || c.node.Fabric != node.DefaultFabric {
		t.Fatalf("config %+v", c)
	}
	// The agent originates nothing and imports every route the reflectors send.
	if !c.speaker.ReceiveOnly || c.speaker.OriginateOnly || c.speaker.Restarting {
		t.Fatalf("speaker %+v: want receive-only", c.speaker)
	}
	if c, err := parseFlags([]string{"--vtep-address=192.168.1.11", "--rr=192.168.1.1", "--asn=4200000001"}); err != nil || c.speaker.ASN != 4200000001 {
		t.Fatalf("a four-octet AS: %+v, %v", c, err)
	}
	if c, err := parseFlags([]string{"--vtep-address=192.168.1.11", "--rr=192.168.1.1", "--fabric=blue"}); err != nil || c.node.Fabric != "blue" {
		t.Fatalf("--fabric: %+v, %v", c, err)
	}
	if c, err := parseFlags([]string{"--vtep-address=192.168.1.11", "--rr=192.168.1.1", "--sysctl-dir=/host/proc/sys/net"}); err != nil || c.dataplane.SysctlDir != "/host/proc/sys/net" {
		t.Fatalf("--sysctl-dir: %+v, %v", c, err)
	}
	pw := writePassword(t, "s3cret")
	if c, err := parseFlags([]string{"--vtep-address=192.168.1.11", "--rr=192.168.1.1", "--bgp-password-file=" + pw, "--ttl-security-hops=1"}); err != nil ||
		c.speaker.Password != "s3cret" || c.speaker.TTLSecurityHops != 1 {
		t.Fatalf("auth: %+v, %v", c, err)
	}
	ok := []string{"--vtep-address=192.168.1.11", "--rr=192.168.1.1"}
	for _, bad := range [][]string{
		{"--rr=192.168.1.1"},
		{"--vtep-address=fd00::1", "--rr=192.168.1.1"},
		{"--vtep-address=192.168.1.11"},
		append(slices.Clone(ok), "--endpoint=/run/x.sock"),
		append(slices.Clone(ok), "--tap-queues=0"),
		append(slices.Clone(ok), "--fabric="),
		append(slices.Clone(ok), "--fabric=int:1"),
		append(slices.Clone(ok), "--asn=0"),
		append(slices.Clone(ok), "--asn=4294967296"),
		append(slices.Clone(ok), "--graceful-restart-time=0"),
		append(slices.Clone(ok), "--graceful-restart-time=4096"),
		append(slices.Clone(ok), "--bgp-password-file=/nonexistent"),
		append(slices.Clone(ok), "--ttl-security-hops=255"),
		{"--what"},
	} {
		if _, err := parseFlags(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

// TestRunServesAndProgramsTheFabric runs the agent as the binary does, in a
// user and network namespace, on a reflector with a password and GTSM: it
// serves the NetworkPlugin on --endpoint, programs the FDB of an attached
// VNI from the routes a backend originates, and leaves the kernel's devices
// when it stops.
func TestRunServesAndProgramsTheFabric(t *testing.T) {
	userns.Require(t)
	const password = "fabric-secret"
	backendAddr, vtep := bgptest.Loopback(t), bgptest.Loopback(t)
	port := bgptest.FreePort(t)
	reflector, err := rr.Start(context.Background(), rr.Config{
		RouterID: "10.255.255.254", ListenAddresses: []string{"127.0.0.1"}, Port: port,
		Clients: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, Originators: []netip.Addr{netip.MustParseAddr(backendAddr)},
		HoldTime: 9, KeepaliveInterval: 3, DeferralTime: 60, Password: password, TTLSecurityHops: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reflector.Stop)
	rrAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
	remote := routes.Route{Kind: routes.MACIP, VNI: 7, Node: "192.0.2.2", MAC: "02:ec:00:00:00:02", IP: "10.1.0.6", LocalPref: routes.PrefActive, Epoch: 1}
	bgptest.Speaker(t, speaker.Config{RouterID: backendAddr, LocalAddress: backendAddr, RRs: []string{rrAddr}, OriginateOnly: true,
		Password: password, TTLSecurityHops: 1, HoldTime: 9, KeepaliveInterval: 3}, routes.Fabric([]routes.Route{remote})...)

	dir := shorttmp.Dir(t, "node") // unix socket paths are short
	endpoint := "unix://" + filepath.Join(dir, "run", "node.sock")
	c, err := parseFlags([]string{"--vtep-address=" + vtep, "--rr=" + rrAddr, "--endpoint=" + endpoint, "--state-dir=" + t.TempDir(),
		"--bgp-password-file=" + writePassword(t, password), "--ttl-security-hops=1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// done is closed when run returned; runErr is what it returned.
	done := make(chan struct{})
	var runErr error
	go func() { defer close(done); runErr = run(ctx, c, slog.New(slog.NewTextHandler(os.Stderr, nil))) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("run did not return")
		}
	})

	conn, err := socket.Dial(endpoint, grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	callCtx, callCancel := context.WithTimeout(ctx, 30*time.Second)
	defer callCancel()
	gctx := evpncontext.Context{Network: "net-1", VNI: 7, MAC: "02:ec:00:00:00:01", IP: "10.1.0.5", PrefixLen: 24, MTU: 1450}
	resp, err := networkpluginv1alpha1.NewNetworkPluginClient(conn).Attach(callCtx, &networkpluginv1alpha1.AttachRequest{
		AttachmentId: "att-1", Subject: &corev1alpha1.NetworkSubject{MachineId: "m1", Interface: "eth0"}, Epoch: 1,
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Context: gctx.Encode(),
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
	})
	if err != nil {
		t.Fatal(err)
	}
	if b, err := evpncontext.DecodeBinding(resp.GetBinding()); err != nil || b.VTEP.String() != vtep || resp.GetDevice().GetTap().GetName() != node.TapName("att-1") {
		t.Fatalf("Attach = %v", resp)
	}

	want := dataplane.FDB{Flood: []string{"192.0.2.2"}, Unicast: map[string]string{remote.MAC: "192.0.2.2"}, Neigh: map[string]string{remote.IP: remote.MAC},
		Ports: map[string]string{remote.MAC: "vx-7", gctx.MAC: node.TapName("att-1")}, Checked: true}
	var got dataplane.FDB
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if got, err = (dataplane.Netlink{}).ReadFDB(7); err == nil && got.Equal(want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the FDB of VNI 7 is %+v (%v), want %+v", got, err, want)
		}
	}

	_ = conn.Close() // a stop waits for open connections, up to gracePeriod
	stopped := time.Now()
	cancel()
	select {
	case <-done:
		if runErr != nil {
			t.Fatalf("run returned %v", runErr)
		}
		if d := time.Since(stopped); d >= gracePeriod {
			t.Fatalf("run took %v to stop with no call open", d)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("run did not return")
	}
	if taps, err := (dataplane.Netlink{}).Taps(); err != nil || !slices.Contains(taps, node.TapName("att-1")) {
		t.Fatalf("taps after the agent stopped: %v (%v), want its tap kept", taps, err)
	}
	if got, err := (dataplane.Netlink{}).ReadFDB(7); err != nil || !got.Equal(want) {
		t.Fatalf("the FDB after the agent stopped: %+v (%v)", got, err)
	}
}

// --help lists the flags with what they mean, and is no failure.
func TestHelpListsTheFlags(t *testing.T) {
	_, err := parseFlags([]string{"--help"})
	if !errors.Is(err, flag.ErrHelp) || !strings.Contains(err.Error(), "The fabric's AS. (default 65000)") {
		t.Errorf("--help: %v", err)
	}
	if code := runMain([]string{"--help"}); code != 0 {
		t.Errorf("--help: exit %d", code)
	}
}
