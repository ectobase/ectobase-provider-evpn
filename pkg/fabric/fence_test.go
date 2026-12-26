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
)

// lost is central's Fence of s up to upTo.
func lost(b *Backend, s *corev1alpha1.NetworkSubject, upTo int64) error {
	_, err := b.Fence(context.Background(), &networkruntimev1alpha1.FenceRequest{Subject: s, UpToEpoch: upTo, Reason: "HostLost"})
	return err
}

func subjectOf(machine string) *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"}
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
	m1, m2, m3 := runs("m1", "01"), runs("m2", "02"), runs("m3", "03")
	given(t, b, m1, m2, m3)
	must(t, m1.commit(b, 11, hostA, nodeA))
	must(t, m2.commit(b, 11, hostA, nodeA))
	for range 2 {
		must(t, m1.fence(b, 11))
		expectRoutes(t, rec, m2.route(11, nodeA))
		b = restarted(t, st, rec)
	}
	expectReason(t, assessFor(t, b, m1.cell, targetOf(hostA, nodeA))[0], "")
	must(t, m2.commit(b, 11, hostA, nodeA))
	must(t, m3.commit(b, 11, hostA, nodeA))
	expectRoutes(t, rec, m2.route(11, nodeA), m3.route(11, nodeA))
	must(t, m2.fence(b, 11))
	must(t, m3.fence(b, 11))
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
			m1, m9 := runs("m1", "01"), runs("m9", "01")
			given(t, b, m1, m9)
			must(t, m1.commit(b, 17, hostA, nodeA))
			must(t, m1.fence(b, 17))
			must(t, m1.commit(b, 18, hostAt(next), next))
			want := m1.route(18, next)
			for range 2 {
				refused(t, "the old epoch's late Commit", m1.commit(b, 17, hostA, nodeA), eristatus.ReasonFenced, 0)
				must(t, m1.fence(b, 17))
				expectRoutes(t, rec, want)
				b = restarted(t, st, rec)
				knowsHosts(t, b, m1.cell)
			}

			must(t, m1.fence(b, 18))
			must(t, m9.commit(b, 11, hostB, nodeB))
			refused(t, "a late Commit beside the MAC's next user", m1.commit(b, 18, hostAt(next), next), eristatus.ReasonFenced, 0)
			expectRoutes(t, rec, m9.route(11, nodeB))
		})
	}
}

// TestAHostLossCostsOneWritePerFence: every one of 100 interfaces on a lost host
// is fenced: one write each, and a repeated Fence writes nothing.
func TestAHostLossCostsOneWritePerFence(t *testing.T) {
	const n = 100
	b, st, rec := newBackend(t)
	machine := func(i int) delegated { return runs(fmt.Sprintf("m%d", i), fmt.Sprintf("%02x", i)) }
	for i := range n {
		given(t, b, machine(i))
		must(t, machine(i).commit(b, 11, hostA, nodeA))
	}
	puts := st.puts
	for range 2 {
		for i := range n {
			must(t, machine(i).fence(b, 11))
		}
		if st.puts != puts+n {
			t.Fatalf("fencing %d interfaces of a lost host, repeated too, took %d writes", n, st.puts-puts)
		}
		expectRoutes(t, rec)
	}
}
