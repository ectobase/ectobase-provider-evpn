// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
)

func TestMain(m *testing.M) { os.Exit(kubetest.Main(m)) }

func network(ns, name, cidr string, mtu int32) *evpnv1alpha1.Network {
	return &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: evpnv1alpha1.NetworkSpec{CIDR: cidr, MTU: mtu}}
}

func TestNetworkValidation(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	for _, tc := range []struct {
		name, cidr string
		mtu        int32
		want       string
	}{
		{"ipv6", "fd00::/64", 0, "cidr must be an IPv4 CIDR"},
		{"not-a-cidr", "10.0.0.1", 0, "cidr must be an IPv4 CIDR"},
		{"too-small", "10.0.0.0/31", 0, "a prefix of /30 or shorter"},
		{"tiny-mtu", "10.0.0.0/24", 100, "spec.mtu"},
	} {
		err := c.Create(ctx, network(ns, tc.name, tc.cidr, tc.mtu))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error with %q", tc.name, err, tc.want)
		}
	}
	n := network(ns, "blue", "10.10.0.0/24", 0)
	if err := c.Create(ctx, n); err != nil {
		t.Fatal(err)
	}
	n.Spec.CIDR = "10.20.0.0/24"
	if err := c.Update(ctx, n); err == nil || !strings.Contains(err.Error(), "cidr is immutable") {
		t.Fatalf("changing the cidr: %v", err)
	}
}

func TestNetworkLeaseOnlyGrantsChange(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	l := &evpnv1alpha1.NetworkLease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "m.eth0"},
		Spec:       evpnv1alpha1.NetworkLeaseSpec{Network: "blue", MachineID: "m", Interface: "eth0", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", Grants: []string{"g1"}},
	}
	if err := c.Create(ctx, l); err != nil {
		t.Fatal(err)
	}
	l.Spec.Grants = append(l.Spec.Grants, "g2")
	if err := c.Update(ctx, l); err != nil {
		t.Fatalf("adding a grant: %v", err)
	}
	l.Spec.IP = "10.10.0.3"
	if err := c.Update(ctx, l); err == nil || !strings.Contains(err.Error(), "only grants may change") {
		t.Fatalf("changing the address: %v", err)
	}
}

// TestFabricSubjectKeepsTheTracker: a SubjectState stored in a
// FabricSubject comes back whole, and restores a tracker.
func TestFabricSubjectKeepsTheTracker(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	tr := subject.NewTracker(subject.BackendTier)
	for _, err := range []error{tr.Acquire("m/eth0", "a1", 1, subject.Active), tr.Acquire("m/eth0", "a2", 2, subject.MigrationTarget), tr.Fence("m/eth0", 1)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	tr.Release("m/eth0", "a0")
	st, _ := tr.Snapshot("m/eth0")
	raw, _ := json.Marshal(st)
	fs := &evpnv1alpha1.FabricSubject{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "fs-1"},
		Spec: evpnv1alpha1.FabricSubjectSpec{MachineID: "m", Interface: "eth0", Tracker: &runtime.RawExtension{Raw: raw},
			Attachments: []evpnv1alpha1.FabricAttachment{{ID: "a1", Epoch: 1, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", VNI: 10001, Context: []byte(`{"vni":10001}`)}}},
	}
	if err := c.Create(context.Background(), fs); err != nil {
		t.Fatal(err)
	}
	got := &evpnv1alpha1.FabricSubject{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(fs), got); err != nil {
		t.Fatal(err)
	}
	var back subject.SubjectState
	if err := json.Unmarshal(got.Spec.Tracker.Raw, &back); err != nil {
		t.Fatal(err)
	}
	t2 := subject.NewTracker(subject.BackendTier)
	if err := t2.Restore("m/eth0", back); err != nil {
		t.Fatal(err)
	}
	if again, _ := t2.Snapshot("m/eth0"); !jsonEqual(again, st) {
		t.Fatalf("restored %+v, want %+v", again, st)
	}
	if string(got.Spec.Attachments[0].Context) != `{"vni":10001}` {
		t.Fatalf("attachment %+v", got.Spec.Attachments[0])
	}
}

func jsonEqual(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}
