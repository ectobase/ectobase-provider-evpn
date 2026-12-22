// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"testing"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

func commitOf(b *Backend, machine, id string, node string) error {
	_, err := b.Commit(context.Background(), &networkruntimev1alpha1.CommitRequest{
		AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"},
		Epoch: 1, Mode: active, Context: gctxOf("02:ec:00:00:00:" + id[len(id)-2:]), Binding: bindingOf(node, "02:ec:00:00:00:"+id[len(id)-2:]),
	})
	return err
}

func withdrawOf(b *Backend, machine, id string) error {
	_, err := b.Withdraw(context.Background(), &networkruntimev1alpha1.WithdrawRequest{
		AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"}, Epoch: 1,
	})
	return err
}

// TestSubjectsOfGoneMachinesAreCollected (final review I2): a subject
// whose Machine is gone (a Machine UID is never used again) and whose
// attachments are all withdrawn is deleted from the store; one with a live
// attachment, or whose Machine exists, stays.
func TestSubjectsOfGoneMachinesAreCollected(t *testing.T) {
	st, rec := &countingStore{MemoryStore: NewMemoryStore()}, &recorder{}
	machines := map[string]bool{"kept": true}
	b, err := New(context.Background(), Config{Store: st, Originator: rec,
		Machines: func(context.Context) (map[string]bool, error) { return machines, nil }})
	must(t, err)
	must(t, commitOf(b, "gone", "a01", nodeA))
	must(t, withdrawOf(b, "gone", "a01"))
	must(t, commitOf(b, "kept", "a02", nodeA))
	must(t, withdrawOf(b, "kept", "a02"))
	must(t, commitOf(b, "live", "a03", nodeA)) // its Machine is gone, its grant not yet
	b.collect(context.Background())
	for key, want := range map[string]bool{"gone/eth0": false, "kept/eth0": true, "live/eth0": true} {
		s, err := st.Get(context.Background(), key)
		must(t, err)
		if (s != nil) != want {
			t.Fatalf("subject %s stored: %v, want %v", key, s != nil, want)
		}
	}
	if len(rec.routes()) != 2 {
		t.Fatalf("routes %+v, want live's and its IMET", rec.routes())
	}
}
