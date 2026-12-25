// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"
	"testing"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// lost fences s up to upTo, as the subject of a lost host.
func lost(b *Backend, s *corev1alpha1.NetworkSubject, upTo int64) error {
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: s, UpToEpoch: upTo, Reason: "HostLost"})
	return err
}

func subjectOf(machine string) *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"}
}

// commitAt commits machine's epoch on node. Its MAC ends in tail.
func commitAt(b *Backend, machine, tail string, epoch int64, node string) error {
	m := "02:ec:00:00:00:" + tail
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: fmt.Sprintf("%s.%d", machine, epoch), Subject: subjectOf(machine), Epoch: epoch, Mode: active, Context: gctxOf(m), Binding: bindingOf(node, m)})
	return err
}

func routeAt(tail string, epoch uint32, node string) routes.Route {
	r := route(node, epoch, routes.PrefActive)
	r.MAC = "02:ec:00:00:00:" + tail
	return r
}

// TestTheBackendsCapabilities: it takes delegations, and says that its Fence needs no
// host to be named; it does not claim to cut off by addresses.
func TestTheBackendsCapabilities(t *testing.T) {
	b, _, _ := newBackend(t)
	info, err := b.identity.GetInfo(context.Background(), &identityv1alpha1.GetInfoRequest{})
	must(t, err)
	caps := info.GetCapabilities()
	for _, c := range []string{capability.SubjectFencing, capability.Delegation} {
		if caps[c] != "true" {
			t.Errorf("%s = %q, want true", c, caps[c])
		}
	}
	if got, ok := caps["eri.ectobase.dev/address-fencing"]; ok {
		t.Errorf("address-fencing = %q, want none", got)
	}
}

// TestAFenceCutsOffItsSubjectAlone: two Machines ran on a host that is lost. The
// Fence of one takes that one's route and leaves the other's, the host's flooding
// entry and its readiness as they are, until the other's own Fence. A new process
// does the same.
func TestAFenceCutsOffItsSubjectAlone(t *testing.T) {
	b, st, rec := newBackend(t)
	must(t, commitAt(b, "m1", "01", 1, nodeA))
	must(t, commitAt(b, "m2", "02", 1, nodeA))
	for range 2 {
		must(t, lost(b, subjectOf("m1"), 1))
		expectRoutes(t, rec, routeAt("02", 1, nodeA))
		b = restarted(t, st, rec)
	}
	expectReason(t, assess(t, b, targetOf(hostA, nodeA))[0], "")
	must(t, commitAt(b, "m2", "02", 1, nodeA))
	must(t, commitAt(b, "m3", "03", 1, nodeA))
	expectRoutes(t, rec, routeAt("02", 1, nodeA), routeAt("03", 1, nodeA))
	must(t, lost(b, subjectOf("m2"), 1))
	must(t, lost(b, subjectOf("m3"), 1))
	expectRoutes(t, rec)
}

// TestALostHostIsBack: nothing has to be cleared for a host that returns. The
// Machine's next epoch runs there or elsewhere at once, a late Commit of its old
// one is refused, and the old Fence, repeated however late, leaves the new one.
// So does the MAC of a Machine that is gone: whoever gets it next has its route,
// at a lower epoch too.
func TestALostHostIsBack(t *testing.T) {
	for name, next := range map[string]string{"recovered on the host itself": nodeA, "recovered elsewhere": nodeB} {
		t.Run(name, func(t *testing.T) {
			b, st, rec := newBackend(t)
			must(t, commitAt(b, "m1", "01", 7, nodeA))
			must(t, lost(b, subjectOf("m1"), 7))
			must(t, commitAt(b, "m1", "01", 8, next))
			want := routeAt("01", 8, next)
			for range 2 {
				refused(t, "the old epoch's late Commit", commitAt(b, "m1", "01", 7, nodeA), eristatus.ReasonFenced, 0)
				must(t, lost(b, subjectOf("m1"), 7))
				expectRoutes(t, rec, want)
				b = restarted(t, st, rec)
			}

			must(t, lost(b, subjectOf("m1"), 8))
			must(t, commitAt(b, "m9", "01", 1, nodeB))
			refused(t, "a late Commit beside the MAC's next user", commitAt(b, "m1", "01", 8, next), eristatus.ReasonFenced, 0)
			expectRoutes(t, rec, routeAt("01", 1, nodeB))
		})
	}
}

// TestAHostLossCostsOneWritePerFence: every one of 100 interfaces on a lost host
// is fenced: one write each, and a repeated Fence writes nothing.
func TestAHostLossCostsOneWritePerFence(t *testing.T) {
	const n = 100
	b, st, rec := newBackend(t)
	machine := func(i int) string { return fmt.Sprintf("m%d", i) }
	for i := range n {
		must(t, commitAt(b, machine(i), fmt.Sprintf("%02x", i), 1, nodeA))
	}
	puts := st.puts
	for range 2 {
		for i := range n {
			must(t, lost(b, subjectOf(machine(i)), 1))
		}
		if st.puts != puts+n {
			t.Fatalf("fencing %d interfaces of a lost host, repeated too, took %d writes", n, st.puts-puts)
		}
		expectRoutes(t, rec)
	}
}
