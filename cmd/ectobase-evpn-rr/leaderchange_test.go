// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/fabric"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

// TestAFenceOverALeaderChange: one of two reflectors restarts, and the leader goes
// at the same time. Another replica takes over, fences two VMs and gives one of them
// a new place. The reflector that stayed has the old leader's routes until its
// graceful-restart time ends, and until then no Fence is OK. Once they are, the host
// lets go of the fenced VM and has the other one's new place; it never removed any
// other entry.
func TestAFenceOverALeaderChange(t *testing.T) {
	t.Parallel()
	const vms, kept = 20, 15 * time.Second
	first, second := bgptest.Loopback(t), bgptest.Loopback(t)
	addrs := []string{freeAddr(t), freeAddr(t)}
	flags := []string{"--deferral-time=5", "--originator=" + second}
	rr := startRR(t, addrs[0], first, flags...)
	startRR(t, addrs[1], first, flags...)
	store := fabric.NewMemoryStore()
	hostOf := func(node string) *corev1alpha1.HostIncarnation {
		return &corev1alpha1.HostIncarnation{Name: node, Uid: "uid-" + node}
	}
	lead := func(local string) (*fabric.Backend, *speaker.Speaker) {
		sp, err := speaker.Start(t.Context(), speaker.Config{RouterID: local, LocalAddress: local, RRs: addrs, HoldTime: 9, KeepaliveInterval: 3,
			GracefulRestartTime: uint32(kept / time.Second), Restarting: true, OriginateOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sp.Close)
		b, err := fabric.New(t.Context(), fabric.Config{Store: store, Originator: sp})
		if err != nil {
			t.Fatal(err)
		}
		if err := sp.Connect(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := b.AssessHosts(t.Context(), &networkruntimev1alpha1.AssessHostsRequest{CellUid: "cell-1", Hosts: []*corev1alpha1.HostTarget{
			{Host: hostOf("192.0.2.1"), Addresses: []string{"192.0.2.1"}}, {Host: hostOf("192.0.2.3"), Addresses: []string{"192.0.2.3"}},
		}}); err != nil {
			t.Fatal(err)
		}
		return b, sp
	}
	subject := func(i int) *corev1alpha1.NetworkSubject {
		return &corev1alpha1.NetworkSubject{MachineId: fmt.Sprintf("m%d", i), Interface: "eth0"}
	}
	// The VMs are delegated to one cell, for the epochs 2 to 9.
	ref := func(i int) *corev1alpha1.DelegationRef {
		return &corev1alpha1.DelegationRef{AssignmentUid: fmt.Sprintf("a%d", i), CellUid: "cell-1"}
	}
	context := func(i int) []byte {
		return evpncontext.Context{Network: "net-1", VNI: vni, MAC: mac(i), IP: macAt(i, "192.0.2.1", 1).IP, PrefixLen: 16, MTU: 1450}.Encode()
	}
	delegate := func(b *fabric.Backend, i int) {
		t.Helper()
		if _, err := b.Delegate(t.Context(), &networkruntimev1alpha1.DelegateRequest{Subject: subject(i), Delegation: &corev1alpha1.Delegation{
			AssignmentUid: ref(i).GetAssignmentUid(), CellUid: ref(i).GetCellUid(), BaseEpoch: 1, UpToEpoch: 9, BaseAttachmentId: fmt.Sprintf("m%d", i), Context: context(i),
		}}); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(b *fabric.Backend, i int, node string, epoch int64) {
		t.Helper()
		if _, err := b.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: fmt.Sprintf("m%d.%d", i, epoch), Subject: subject(i), Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Context: context(i), Host: hostOf(node), Delegation: ref(i),
			Binding: evpncontext.Binding{VTEP: netip.MustParseAddr(node), MAC: mac(i)}.Encode(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	fence := func(b *fabric.Backend, i int) error {
		_, err := b.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subject(i), UpToEpoch: 2, Reason: "HostLost", Delegation: ref(i)})
		return err
	}

	b, sp := lead(first)
	var rs []routes.Route
	for i := range vms {
		delegate(b, i)
		commit(b, i, "192.0.2.1", 2)
		rs = append(rs, macAt(i, "192.0.2.1", 2))
	}
	h := startHost(t, 10*time.Millisecond, addrs...)
	h.reaches(t, rs)
	time.Sleep(4 * time.Second) // the sessions with both are up

	stopRR(t, rr)
	sp.Abandon()
	gone := time.Now()
	startRR(t, addrs[0], first, flags...)
	b, _ = lead(second)
	refused := 0
	for i := range 2 {
		for ; ; time.Sleep(10 * time.Millisecond) {
			err := fence(b, i)
			if err == nil {
				break
			}
			if status.Code(err) != codes.Unavailable || time.Since(gone) > kept+20*time.Second {
				t.Fatalf("Fence of m%d, %v after the old leader went: %v", i, time.Since(gone), err)
			}
			refused++
		}
		if took := time.Since(gone); refused == 0 || took < kept-time.Second {
			t.Fatalf("Fence of m%d was OK %v after the old leader went, while a reflector had its route for %v", i, took, kept)
		}
	}
	commit(b, 0, "192.0.2.3", 3)
	h.has(t, append([]routes.Route{macAt(0, "192.0.2.3", 3)}, rs[2:]...))
	for _, m := range h.removed() {
		if m != mac(0) && m != mac(1) {
			t.Fatalf("the host removed %v, want the fenced VMs' at most", h.removed())
		}
	}
	time.Sleep(3 * time.Second)
	h.reaches(t, append([]routes.Route{macAt(0, "192.0.2.3", 3)}, rs[2:]...))
}
