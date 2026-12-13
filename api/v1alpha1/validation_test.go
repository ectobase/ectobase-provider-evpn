// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
		{"too-large", "10.0.0.0/15", 0, "a prefix of /16 or longer"},
		{"not-masked", "10.0.0.1/24", 0, "cidr must be a network address"},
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
	// At most 63 characters (re-review m4): the name is a label value
	// (evpn.ectobase.dev/network) of its leases and claims.
	if err := c.Create(ctx, network(ns, strings.Repeat("n", 63), "10.10.0.0/24", 0)); err != nil {
		t.Fatalf("a 63-character name: %v", err)
	}
	if err := c.Create(ctx, network(ns, strings.Repeat("n", 64), "10.10.0.0/24", 0)); err == nil || !strings.Contains(err.Error(), "at most 63") {
		t.Fatalf("a 64-character name: %v", err)
	}
}

// TestNetworkVNIIsSetOnce: status.vni is 1..65535, and once set it stays.
func TestNetworkVNIIsSetOnce(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	n := network(ns, "blue", "10.10.0.0/24", 0)
	if err := c.Create(ctx, n); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []int32{-1, 65536} {
		m := n.DeepCopy()
		m.Status.VNI = bad
		if err := c.Status().Update(ctx, m); err == nil || !strings.Contains(err.Error(), "status.vni") {
			t.Errorf("vni %d: %v", bad, err)
		}
	}
	n.Status.VNI = 300
	if err := c.Status().Update(ctx, n); err != nil {
		t.Fatal(err)
	}
	n.Status.VNI = 301
	if err := c.Status().Update(ctx, n); err == nil || !strings.Contains(err.Error(), "vni is set once") {
		t.Fatalf("changing the vni: %v", err)
	}
	n.Status.VNI = 0
	if err := c.Status().Update(ctx, n); err == nil || !strings.Contains(err.Error(), "vni is set once") {
		t.Fatalf("removing the vni: %v", err)
	}
}

// TestNetworkLeaseFormats: mac is a canonical unicast MAC, ip a canonical
// IPv4 address, network a Network name.
func TestNetworkLeaseFormats(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	for name, tc := range map[string]struct {
		mutate func(*evpnv1alpha1.NetworkLeaseSpec)
		want   string
	}{
		"upper-case mac": {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.MAC = "02:EC:00:00:00:01" }, "spec.mac"},
		"dashed mac":     {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.MAC = "02-ec-00-00-00-01" }, "spec.mac"},
		"multicast mac":  {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.MAC = "03:ec:00:00:00:01" }, "unicast"},
		"ipv6":           {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.IP = "fd00::2" }, "ip must be"},
		"not an ip":      {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.IP = "10.10.0.300" }, "ip must be"},
		"bad network":    {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.Network = "Blue_1" }, "spec.network"},
		"no machine":     {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.MachineID = "" }, "spec.machineID"},
		"no interface":   {func(s *evpnv1alpha1.NetworkLeaseSpec) { s.Interface = "" }, "spec.interface"},
	} {
		l := &evpnv1alpha1.NetworkLease{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "m.eth0"},
			Spec:       evpnv1alpha1.NetworkLeaseSpec{Network: "blue", MachineID: "m", Interface: "eth0", MAC: "02:ec:00:00:00:01", IP: "10.10.0.2", Grants: []string{"g1"}},
		}
		tc.mutate(&l.Spec)
		if err := c.Create(context.Background(), l); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error with %q", name, err, tc.want)
		}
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
	st, ok := tr.Snapshot("m/eth0")
	if !ok || len(st.ReleasedIDs) != 1 || st.ReleasedIDs[0] != "a0" || st.FencedUpTo != 1 || st.Target != 2 {
		t.Fatalf("Snapshot = %+v, %v: want a0 released, fenced up to 1, target 2", st, ok)
	}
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

// TestNetworkAddressClaimIsTheAddress: a claim's name is derived from its
// network and address (so the apiserver keeps one claim per address), its
// address has its kind's format, and its spec never changes.
func TestNetworkAddressClaimIsTheAddress(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	if got := evpnv1alpha1.ClaimName("blue", evpnv1alpha1.AddressMAC, "02:ec:00:00:00:01"); got != "blue.mac.02-ec-00-00-00-01" {
		t.Fatalf("ClaimName of a MAC = %s", got)
	}
	if got := evpnv1alpha1.ClaimName("blue", evpnv1alpha1.AddressIP, "10.10.0.2"); got != "blue.10.10.0.2" {
		t.Fatalf("ClaimName of an IP = %s", got)
	}
	claim := func(name string, kind evpnv1alpha1.AddressKind, addr string) *evpnv1alpha1.NetworkAddressClaim {
		return &evpnv1alpha1.NetworkAddressClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec:       evpnv1alpha1.NetworkAddressClaimSpec{Network: "blue", Kind: kind, Address: addr, MachineID: "m", Interface: "eth0"},
		}
	}
	for name, tc := range map[string]struct {
		claim *evpnv1alpha1.NetworkAddressClaim
		want  string
	}{
		"another name":   {claim("blue.10.10.0.3", evpnv1alpha1.AddressIP, "10.10.0.2"), "name must be"},
		"mac by ip name": {claim("blue.02-ec-00-00-00-01", evpnv1alpha1.AddressMAC, "02:ec:00:00:00:01"), "name must be"},
		"ipv6":           {claim("blue.fd00..2", evpnv1alpha1.AddressIP, "fd00::2"), "address must be"},
		"upper-case mac": {claim("blue.mac.02-EC-00-00-00-01", evpnv1alpha1.AddressMAC, "02:EC:00:00:00:01"), "address must be"},
		"multicast mac":  {claim("blue.mac.03-ec-00-00-00-01", evpnv1alpha1.AddressMAC, "03:ec:00:00:00:01"), "address must be"},
		"unknown kind":   {claim("blue.10.10.0.2", "IPv6", "10.10.0.2"), "spec.kind"},
		"no machine id": {func() *evpnv1alpha1.NetworkAddressClaim {
			c := claim("blue.10.10.0.2", evpnv1alpha1.AddressIP, "10.10.0.2")
			c.Spec.MachineID = ""
			return c
		}(), "spec.machineID"},
	} {
		if err := c.Create(ctx, tc.claim); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error with %q", name, err, tc.want)
		}
	}
	ip := claim("blue.10.10.0.2", evpnv1alpha1.AddressIP, "10.10.0.2")
	if err := c.Create(ctx, ip); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, claim("blue.mac.02-ec-00-00-00-01", evpnv1alpha1.AddressMAC, "02:ec:00:00:00:01")); err != nil {
		t.Fatal(err)
	}
	ip.Spec.MachineID = "m2"
	if err := c.Update(ctx, ip); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("taking over a claim: %v", err)
	}
}

// TestFabricSubjectLeaderTokenNeverLowers: a write with a lower leader
// token than the stored one (a deposed leader's) is refused; an equal or
// higher one, and a write that keeps it, pass.
func TestFabricSubjectLeaderTokenNeverLowers(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	fs := &evpnv1alpha1.FabricSubject{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "fs-1"},
		Spec: evpnv1alpha1.FabricSubjectSpec{MachineID: "m", Interface: "eth0", LeaderToken: 3}}
	if err := c.Create(ctx, fs); err != nil {
		t.Fatal(err)
	}
	fs.Spec.Interface, fs.Spec.LeaderToken = "eth0", 3
	fs.Spec.Attachments = []evpnv1alpha1.FabricAttachment{{ID: "a", Epoch: 1, Node: "192.0.2.1", MAC: "02:ec:00:00:00:01", VNI: 1}}
	if err := c.Update(ctx, fs); err != nil {
		t.Fatalf("a write with the same token: %v", err)
	}
	stale := fs.DeepCopy()
	stale.Spec.LeaderToken = 2
	if err := c.Update(ctx, stale); err == nil || !strings.Contains(err.Error(), "leader token") {
		t.Fatalf("a write with a lower token: %v", err)
	}
	stale.Spec.LeaderToken = 0
	if err := c.Update(ctx, stale); err == nil || !strings.Contains(err.Error(), "leader token") {
		t.Fatalf("a write without a token: %v", err)
	}
	fs.Spec.LeaderToken = 4
	if err := c.Update(ctx, fs); err != nil {
		t.Fatalf("a write with a higher token: %v", err)
	}
}

// TestNetworkVNIClaimIsTheVNI: a claim is named by its VNI, so the
// apiserver admits one per VNI; it is immutable.
func TestNetworkVNIClaimIsTheVNI(t *testing.T) {
	c, _ := kubetest.Start(t)
	ctx := context.Background()
	claim := func(name string, vni int32, uid string) *evpnv1alpha1.NetworkVNIClaim {
		return &evpnv1alpha1.NetworkVNIClaim{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: evpnv1alpha1.NetworkVNIClaimSpec{VNI: vni, Network: evpnv1alpha1.NetworkReference{Namespace: "ns", Name: "blue", UID: uid}}}
	}
	if err := c.Create(ctx, claim("65001", 65002, "u1")); err == nil || !strings.Contains(err.Error(), "name must be the VNI") {
		t.Fatalf("a claim named after another VNI: %v", err)
	}
	if err := c.Create(ctx, claim("70000", 70000, "u1")); err == nil {
		t.Fatal("a VNI above 65535 was claimed")
	}
	ok := claim(evpnv1alpha1.VNIClaimName(65001), 65001, "u1")
	if err := c.Create(ctx, ok); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, claim("65001", 65001, "u2")); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("a second claim of the VNI: %v, want AlreadyExists", err)
	}
	ok.Spec.Network.UID = "u2"
	if err := c.Update(ctx, ok); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("changing the claim: %v", err)
	}
}

// TestNetworkMTUIsImmutable: grants' contexts carry the MTU from their
// Prepare, so a Network's MTU never changes: set, changed or removed.
func TestNetworkMTUIsImmutable(t *testing.T) {
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	ctx := context.Background()
	with, without := network(ns, "with", "10.10.0.0/24", 1400), network(ns, "without", "10.10.0.0/24", 0)
	for _, n := range []*evpnv1alpha1.Network{with, without} {
		if err := c.Create(ctx, n); err != nil {
			t.Fatal(err)
		}
	}
	for name, change := range map[string]func(){
		"changed": func() { with.Spec.MTU = 1300 },
		"removed": func() { with.Spec.MTU = 0 },
		"set":     func() { without.Spec.MTU = 1300 },
	} {
		with.Spec.MTU, without.Spec.MTU = 1400, 0
		change()
		n := with
		if name == "set" {
			n = without
		}
		if err := c.Update(ctx, n); err == nil || !strings.Contains(err.Error(), "mtu is immutable") {
			t.Errorf("mtu %s: %v", name, err)
		}
	}
}
