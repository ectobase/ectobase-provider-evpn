// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

//go:build kindsmoke

// Package kindsmoke is the part of hack/kind-smoke.sh that runs on the kind
// node, next to the chart's agent: it attaches an interface through the
// agent's socket and checks the devices and sysctls the agent made in the
// node's network namespace (the pod's, with hostNetwork).
package kindsmoke

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vishvananda/netlink"
	"google.golang.org/grpc"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"

	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/node"
)

func TestAttachThroughTheChartsAgent(t *testing.T) {
	endpoint, vtep := os.Getenv("ECTOBASE_SMOKE_ENDPOINT"), os.Getenv("ECTOBASE_SMOKE_VTEP")
	if endpoint == "" || vtep == "" {
		t.Fatal("ECTOBASE_SMOKE_ENDPOINT and ECTOBASE_SMOKE_VTEP are required")
	}
	conn, err := socket.Dial(endpoint, grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := networkpluginv1alpha1.NewNetworkPluginClient(conn)
	subject := &corev1alpha1.NetworkSubject{MachineId: "smoke", Interface: "eth0"}
	gctx := evpncontext.Context{Network: "net-1", VNI: 7, MAC: "02:ec:00:00:00:01", IP: "10.1.0.5", PrefixLen: 24, MTU: 1450}
	resp, err := client.Attach(ctx, &networkpluginv1alpha1.AttachRequest{
		AttachmentId: "att-smoke", Subject: subject, Epoch: 1,
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Context: gctx.Encode(),
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	tap := node.TapName("att-smoke")
	if b, err := evpncontext.DecodeBinding(resp.GetBinding()); err != nil || b.VTEP.String() != vtep || resp.GetDevice().GetTap().GetName() != tap {
		t.Fatalf("Attach = %v, want VTEP %s and tap %s (%v)", resp, vtep, tap, err)
	}
	for _, name := range []string{tap, dataplane.BridgeName(7), "vx-7"} {
		if _, err := netlink.LinkByName(name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The agent's nftables table exempts its bridge from the node's
	// conntrack and NAT (kindnet's masquerade, kube-proxy).
	if got, err := dataplane.Exempted(); err != nil || !slices.Equal(got, []string{dataplane.BridgeName(7)}) {
		t.Errorf("the agent's nftables table holds %v (%v), want %s", got, err, dataplane.BridgeName(7))
	}
	// Written through the pod's /host/proc/sys/net.
	for name, want := range map[string]string{
		"ipv4/conf/br-7/arp_ignore": "8", "ipv4/conf/br-7/rp_filter": "1", "ipv6/conf/" + tap + "/disable_ipv6": "1",
	} {
		b, err := os.ReadFile("/proc/sys/net/" + name)
		if got := strings.TrimSpace(string(b)); err != nil || got != want {
			t.Errorf("%s = %q (%v), want %s", name, got, err, want)
		}
	}
	if _, err := client.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: "att-smoke", Subject: subject, Epoch: 1}); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	if _, err := netlink.LinkByName(tap); err == nil {
		t.Errorf("%s is still there after the Detach", tap)
	}
	if got, err := dataplane.Exempted(); err != nil || got != nil {
		t.Errorf("after the last Detach the agent's nftables table holds %v (%v), want no table", got, err)
	}
}
