// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// onNetwork is an ACTIVE Attach of machine's eth0 on VNI 7, which network has. The MAC is
// the machine's, so that no two of them share one.
func onNetwork(id, network, machine, mac string) *networkpluginv1alpha1.AttachRequest {
	c := gctx
	c.Network, c.MAC = network, mac
	return &networkpluginv1alpha1.AttachRequest{AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"}, Epoch: 1,
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Context: c.Encode(), AcceptedDeviceKinds: tapOK}
}

const (
	mac1 = "02:ec:00:00:00:01"
	mac2 = "02:ec:00:00:00:02"
	mac3 = "02:ec:00:00:00:03"
)

// waits: the Attach is refused as one that core repeats, without a word of whose the
// bridge is, and leaves nothing.
func waits(t *testing.T, n *Node, when string, req *networkpluginv1alpha1.AttachRequest) {
	t.Helper()
	before := len(n.Locals()[7])
	_, err := n.Attach(context.Background(), req)
	if eristatus.Reason(err) != eristatus.ReasonConflict || !strings.Contains(err.Error(), "another network still uses VNI 7") {
		t.Fatalf("%s: %v, want a CONFLICT that says what it waits for", when, err)
	}
	if strings.Contains(err.Error(), "m-old") || strings.Contains(err.Error(), "net-old") {
		t.Errorf("%s: the answer names the other network: %v", when, err)
	}
	if got := len(n.Locals()[7]); got != before {
		t.Errorf("%s: the refused attachment is on record", when)
	}
	if taps, err := n.cfg.Dataplane.Taps(); err != nil || strings.Contains(strings.Join(taps, " "), TapName(req.GetAttachmentId())) {
		t.Errorf("%s: the refused attachment has a tap: %v, %v", when, taps, err)
	}
}

// TestTwoNetworksNeverShareABridge: a VNI that a new Network got while this host still
// has an interface of the one before stays that one's here, over a restart of the agent
// too, until the last such interface is gone.
func TestTwoNetworksNeverShareABridge(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	attach := func(req *networkpluginv1alpha1.AttachRequest) {
		t.Helper()
		_, err := n.Attach(context.Background(), req)
		must(t, err)
	}
	detach := func(id, machine string) {
		t.Helper()
		_, err := n.Detach(context.Background(), detachOf(id, machine))
		must(t, err)
	}
	attach(onNetwork("old-1", "net-old", "m-old-1", mac1))
	attach(onNetwork("old-2", "net-old", "m-old-2", mac2)) // the same network's join
	late := onNetwork("new", "net-new", "m-new", mac3)
	waits(t, n, "beside two", late)
	waits(t, n, "under a MAC that the other network has as well", onNetwork("new-too", "net-new", "m-new-too", mac1))

	n.Close()
	n, _ = newNode(t, dir, dp)
	waits(t, n, "after a restart", late)
	attach(onNetwork("old-1", "net-old", "m-old-1", mac1)) // repeated

	detach("old-1", "m-old-1")
	waits(t, n, "beside one", late)
	failOn(dp, "DeleteTap "+TapName("old-2"))
	if _, err := n.Detach(context.Background(), detachOf("old-2", "m-old-2")); err == nil {
		t.Fatal("a Detach that left the tap was OK")
	}
	waits(t, n, "beside a tap that did not go", late)
	failOn(dp, "DeleteVNI 7")
	detach("old-2", "m-old-2")
	waits(t, n, "beside the bridge alone, which did not go", late)
	dp.Fail = nil
	must(t, n.Repair())
	attach(late)
	if got := n.Locals()[7]; len(got) != 1 || got[0].MAC != mac3 {
		t.Fatalf("on VNI 7: %+v, want the new network's interface alone", got)
	}
	waits(t, n, "the other way round", onNetwork("old-3", "net-old", "m-old-3", mac1))
}

// TestABridgeStaysItsNetworksWithoutNodeJSON: the kernel's bridge says whose it is. A
// tap that a VM has open, but node.json lost, keeps another network out, and its own
// network's interfaces can come back.
func TestABridgeStaysItsNetworksWithoutNodeJSON(t *testing.T) {
	userns.Require(t)
	cleanDevices(t)
	dir, dp := t.TempDir(), dataplane.Netlink{}
	n, _ := newNode(t, dir, dp)
	var closers []func()
	old := []*networkpluginv1alpha1.AttachRequest{onNetwork("old-1", "net-old", "m-old-1", mac1), onNetwork("old-2", "net-old", "m-old-2", mac2)}
	for _, req := range old {
		_, err := n.Attach(context.Background(), req)
		must(t, err)
		closers = append(closers, openTap(t, TapName(req.GetAttachmentId())))
	}
	n = losesState(t, n, dir, dp)
	late := onNetwork("new", "net-new", "m-new", mac3)
	waits(t, n, "beside two taps of no attachment", late)
	for _, req := range old {
		_, err := n.Attach(context.Background(), req)
		must(t, err)
	}
	n = losesState(t, n, dir, dp)
	for _, closeTap := range closers {
		waits(t, n, "with a tap open", late)
		closeTap()
		must(t, n.Repair())
	}
	_, err := n.Attach(context.Background(), late)
	must(t, err)
	expectDevices(t, dp, "at the end", []string{TapName("new")}, 7)
}

// TestAWaitingInterfaceIsLoggedOnce: the log names the one that is waited for, once for
// each.
func TestAWaitingInterfaceIsLoggedOnce(t *testing.T) {
	var logs bytes.Buffer
	d := &fakeDHCP{running: map[string]dhcpd.Lease{}}
	n, err := New(Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dataplane.NewFake(), DHCP: d.serve, Log: slog.New(slog.NewTextHandler(&logs, nil))})
	must(t, err)
	t.Cleanup(n.Close)
	late := onNetwork("new", "net-new", "m-new", mac3)
	for _, id := range []string{"1", "2"} {
		_, err := n.Attach(context.Background(), onNetwork("old-"+id, "net-old", "m-old-"+id, "02:ec:00:00:00:0"+id))
		must(t, err)
	}
	said := func(want int, names string) {
		t.Helper()
		for range 3 {
			waits(t, n, names, late)
		}
		if got := strings.Count(logs.String(), "an interface waits"); got != want || !strings.Contains(logs.String(), names) {
			t.Fatalf("%d lines, want %d, the last with %q:\n%s", got, want, names, logs.String())
		}
	}
	said(1, "attachment old-1 of subject m-old-1/eth0")
	_, err = n.Detach(context.Background(), detachOf("old-1", "m-old-1"))
	must(t, err)
	said(2, "attachment old-2 of subject m-old-2/eth0")
}

// TestAnUpdateToNetworksInTheContext: what an earlier version plumbed names no network.
// It goes on, and keeps its bridge for itself. Nothing new is taken without a network.
func TestAnUpdateToNetworksInTheContext(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	n.Close()
	before := onNetwork("before", "", "m-old", mac1)
	c, err := evpncontext.Decode(before.GetContext())
	must(t, err)
	st := newState()
	st.Boot = recordedBoot(t, dir)
	st.Attachments["before"] = Attachment{MachineID: "m-old", Interface: "eth0", Epoch: 1, Active: true, Context: c, RequestContext: before.GetContext(), Tap: TapName("before"), Queues: 1}
	b, err := json.Marshal(st)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "node.json"), b, 0o600))

	n, _ = newNode(t, dir, dp)
	if _, ok := dp.Tap(TapName("before")); !ok {
		t.Fatal("the attachment of before the update has no tap")
	}
	_, err = n.Attach(context.Background(), before)
	must(t, err)
	waits(t, n, "beside one of no known network", onNetwork("new", "net-new", "m-new", mac3))
	if _, err := n.Attach(context.Background(), onNetwork("another", "", "m-other", mac2)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a new attachment of no known network: %v, want InvalidArgument", err)
	}
	_, err = n.Detach(context.Background(), detachOf("before", "m-old"))
	must(t, err)
	_, err = n.Attach(context.Background(), onNetwork("new", "net-new", "m-new", mac3))
	must(t, err)
}
