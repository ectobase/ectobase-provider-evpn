// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"
	"net/netip"
	"testing"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// scaleCommit commits subject i's attachment: one interface per subject,
// on 50 VNIs and 100 nodes.
func scaleCommit(b *Backend, i int) error {
	m := fmt.Sprintf("02:ec:%02x:%02x:%02x:%02x", byte(i>>24), byte(i>>16), byte(i>>8), byte(i))
	ip := netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}).String()
	c := evpncontext.Context{VNI: uint32(10000 + i%50), MAC: m, IP: ip, PrefixLen: 8, MTU: 1450}.Encode()
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: fmt.Sprintf("a%d", i), Subject: &corev1alpha1.NetworkSubject{MachineId: fmt.Sprintf("m%d", i), Interface: "eth0"},
		Epoch: 1, Mode: active, Context: c, Binding: bindingOf(fmt.Sprintf("192.0.2.%d", 1+i%100), m),
	})
	return err
}

// TestResyncScales (final review I2): with 4,000 interfaces, what the
// networkprovider does every resync interval (a Commit of every Ready
// grant again) and the backend's own resync take under 2 s together.
func TestResyncScales(t *testing.T) {
	const n = 4000
	b, _, rec := newBackend(t)
	start := time.Now()
	for i := range n {
		must(t, scaleCommit(b, i))
	}
	t.Logf("%d first Commits: %v", n, time.Since(start))
	if got := len(rec.routes()); got != n+100 {
		t.Fatalf("%d routes, want %d MAC/IP and %d IMET", got, n, 100)
	}
	start = time.Now()
	for i := range n {
		must(t, scaleCommit(b, i))
	}
	commits := time.Since(start)
	start = time.Now()
	b.resync(context.Background())
	resync := time.Since(start)
	t.Logf("%d repeated Commits: %v; the backend's resync: %v", n, commits, resync)
	if total := commits + resync; total > 2*time.Second && !raceEnabled {
		t.Fatalf("a resync of %d interfaces took %v, want under 2 s", n, total)
	}
}
