// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// scaled is the interface of Machine i: one per Machine, on 50 VNIs.
func scaled(i int) delegated {
	return delegated{subject: subjectOf(fmt.Sprintf("m%d", i)), mac: fmt.Sprintf("02:ec:%02x:%02x:%02x:%02x", byte(i>>24), byte(i>>16), byte(i>>8), byte(i)),
		vni: uint32(10000 + i%50), base: 10, end: 20, assignment: fmt.Sprintf("a-m%d", i), cell: m1InA.cell}
}

// scaledHost is the host of i, one of 100, and the node it is at.
func scaledHost(i int) (*corev1alpha1.HostIncarnation, string) {
	name := fmt.Sprintf("host-%d", i%100)
	return &corev1alpha1.HostIncarnation{Name: name, Uid: name}, fmt.Sprintf("192.0.2.%d", 1+i%100)
}

// scaledHosts tells b the 100 hosts.
func scaledHosts(t *testing.T, b *Backend) {
	t.Helper()
	var hosts []*corev1alpha1.HostTarget
	for i := range 100 {
		h, node := scaledHost(i)
		hosts = append(hosts, targetOf(h, node))
	}
	assessFor(t, b, m1InA.cell, hosts...)
}

func scaleCommit(b *Backend, i int) error {
	h, node := scaledHost(i)
	return scaled(i).commit(b, 11, h, node)
}

// TestResyncScales (final review I2): with 4,000 interfaces, what the
// networkprovider does every resync interval (a Commit of every Ready
// grant again) and the backend's own resync take under 2 s together.
func TestResyncScales(t *testing.T) {
	const n = 4000
	b, _, rec := newBackend(t)
	scaledHosts(t, b)
	start := time.Now()
	for i := range n {
		must(t, scaled(i).give(b))
		must(t, scaleCommit(b, i))
	}
	t.Logf("%d delegations and first Commits: %v", n, time.Since(start))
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
