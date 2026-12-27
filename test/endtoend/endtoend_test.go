// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

// Package endtoend runs Networks over the fabric with real VMs, in the
// NixOS VM test (nix/vmtest/e2e.py): central in-process on the rr node
// (envtest's kube-apiserver and etcd, core's ectobase-apiserver) and the hosts' cell
// (another kube-apiserver and etcd), this
// repo's controller binary there (leader-elected, with exactly the example
// RBAC's permissions; its leader runs the backend, its speaker and core's
// networkprovider), the route reflector there as the example unit, and on
// two hosts provider-cloud-hypervisor's MachineRuntime and this repo's
// agent as the example unit. Every BGP session is authenticated (the
// clients' and the originators' TCP-MD5 passwords) and GTSM-checked. The
// test plays core's parts that are not the networkprovider: it delegates the
// Machines to the cell (central), creates the runs' grants there, switches a migration
// over and fences (the cell's lifecycle controller), attaches and creates the
// machines and reports the bindings (computelet). The addresses core has of a host
// (its computelet's --storage-address) must include its VTEP address: here the
// hosts' one VLAN address is both.
package endtoend

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/node"
)

func TestMain(m *testing.M) {
	if os.Getenv("ECTOBASE_E2E_HOSTA") == "" {
		fmt.Println("endtoend: not in the NixOS VM test (make test-vm); skipping")
		os.Exit(0)
	}
	var err error
	if central, err = centraltest.Start(os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "starting central:", err)
		os.Exit(1)
	}
	var ranges []string
	for _, h := range []string{"HOSTA", "HOSTB"} {
		a, err := netip.ParseAddr(os.Getenv("ECTOBASE_E2E_" + h))
		if err != nil {
			fmt.Fprintf(os.Stderr, "ECTOBASE_E2E_%s: %v\n", h, err)
			os.Exit(1)
		}
		ranges = append(ranges, netip.PrefixFrom(a, a.BitLen()).String())
	}
	if cell, err = central.StartSite(context.Background(), ranges...); err != nil {
		fmt.Fprintln(os.Stderr, "starting the hosts' cell:", err)
		_ = central.Stop()
		os.Exit(1)
	}
	code := m.Run()
	_, _ = cell.Stop(), central.Stop()
	os.Exit(code)
}

// guestDisk is the test guest (nix/test-guest.nix), on the store every VM
// shares: it boots read-only on either host.
func guestDisk(t *testing.T) string {
	d := os.Getenv("ECTOBASE_EVPN_TEST_GUEST")
	if d == "" {
		t.Skip("ECTOBASE_EVPN_TEST_GUEST is not set")
	}
	return d + "/disk.raw"
}

func spec(att *networkpluginv1alpha1.AttachResponse, disk string) *machinev1alpha1.MachineSpec {
	return &machinev1alpha1.MachineSpec{
		Resources:  &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 256 << 20},
		Power:      machinev1alpha1.Power_POWER_ON,
		Interfaces: []*machinev1alpha1.Interface{{Name: "eth0", Model: "virtio", Mac: att.GetMac(), Mtu: att.GetMtu(), Device: att.GetDevice()}},
		Volumes:    []*machinev1alpha1.Volume{{Name: "root", Bus: "virtio", BootOrder: 1, ReadOnly: true, Device: &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: disk}}}},
	}
}

// attach plumbs m's grant on h at epoch in mode, as the computelet does, and
// arranges its release when the test ends.
func attach(t *testing.T, m *vm, h *host, na *runtimev1alpha1.NetworkAttachment, mode corev1alpha1.GrantMode) *networkpluginv1alpha1.AttachResponse {
	t.Helper()
	subj := &corev1alpha1.NetworkSubject{MachineId: m.uid, Interface: "eth0"}
	att, err := h.nn.Attach(context.Background(), &networkpluginv1alpha1.AttachRequest{
		AttachmentId: na.BackendAttachmentID(), Subject: subj, Epoch: na.Spec.Epoch, Mode: mode, Context: na.Status.Context,
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
	})
	if err != nil {
		t.Fatalf("Attach of %s on %s: %v", na.Name, h.name, err)
	}
	atEnd(func() {
		_, _ = h.nn.Detach(context.Background(), &networkpluginv1alpha1.DetachRequest{AttachmentId: na.BackendAttachmentID(), Subject: subj, Epoch: na.Spec.Epoch})
	})
	if b, err := evpncontext.DecodeBinding(att.GetBinding()); err != nil || b.VTEP.String() != h.vtep || b.MAC != att.GetMac() || att.GetDevice().GetTap() == nil {
		t.Fatalf("Attach on %s: %v (%v), want a tap and a binding of its MAC to %s", h.name, att, err, h.vtep)
	}
	return att
}

func create(t *testing.T, h *host, ref *machinev1alpha1.MachineRef, mode corev1alpha1.GrantMode, s *machinev1alpha1.MachineSpec) {
	t.Helper()
	atEnd(func() {
		_, _ = h.mr.DeleteMachine(context.Background(), &machinev1alpha1.DeleteMachineRequest{Ref: ref})
	})
	if _, err := h.mr.CreateMachine(context.Background(), &machinev1alpha1.CreateMachineRequest{Ref: ref, Mode: mode, Spec: s}); err != nil {
		t.Fatalf("CreateMachine on %s: %v", h.name, err)
	}
}

func (h *host) wait(t *testing.T, id, what string, cond func(*machinev1alpha1.Machine) bool) *machinev1alpha1.Machine {
	t.Helper()
	var last *machinev1alpha1.Machine
	eventually(t, fmt.Sprintf("%s: machine %s %s", h.name, id, what), func() bool {
		resp, err := h.mr.GetMachine(context.Background(), &machinev1alpha1.GetMachineRequest{Id: id})
		last = resp.GetMachine()
		return err == nil && cond(last)
	})
	return last
}

// hostIs waits until evpn's report on h in the cell (created, with h's VTEP as its
// address, as the cell's broker does) has the readiness want.
func hostIs(t *testing.T, h *host, want string) {
	t.Helper()
	r, err := central.Report(context.Background(), cell, cell.Cell, h.name, h.vtep)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, h.name+"'s report "+want, func() bool { return centraltest.Readiness(context.Background(), cell, r) == want })
}

func isState(st machinev1alpha1.MachineState) func(*machinev1alpha1.Machine) bool {
	return func(m *machinev1alpha1.Machine) bool { return m.GetState() == st }
}

// leaseRE is what the guest's udhcpc script prints for a lease (bound) or
// a renewed one (nix/test-guest.nix).
var (
	boundRE   = regexp.MustCompile(`ECTOBASE-DHCP ([0-9.]+)/(\d+) mtu (\S+) server (\S+)`)
	renewedRE = regexp.MustCompile(`ECTOBASE-DHCP-RENEW ([0-9.]+)/(\d+) mtu (\S+) server (\S+)`)
)

// start runs machine name on Network network on h at its first epoch, boots it,
// leases its address by DHCP (udhcpc stays in the foreground, to renew), and serves its
// name over HTTP. The lease is a /24 with MTU 1450 (a 1500 fabric), from
// the Network's first address.
func start(t *testing.T, ns, name, network string, h *host) *vm {
	t.Helper()
	m := newVM(t, ns, name, network, h)
	m.grant = grantFor(t, m, first, runtimev1alpha1.GrantModeActive)
	m.attached = attach(t, m, h, m.grant, active)
	m.mac = m.attached.GetMac()
	m.ref = &machinev1alpha1.MachineRef{Id: unique(name), MachineId: m.uid, Epoch: first}
	create(t, h, m.ref, active, spec(m.attached, guestDisk(t)))
	bind(t, m.grant, h, m.attached)
	h.wait(t, m.ref.Id, "RUNNING", isState(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
	m.con = h.exec(t, m.ref)
	m.con.waitFor(t, regexp.MustCompile(`ECTOBASE-GUEST-UP`), 0, 2*time.Minute)
	from := len(m.con.output())
	m.con.send(t, "udhcpc -i eth0 -s /ectobase-dhcp -f -O mtu -t 10 -T 2 -p /tmp/udhcpc.pid 2>/tmp/udhcpc.log &")
	got := m.con.waitFor(t, boundRE, from, 2*time.Minute)
	m.ip = got[1]
	if got[2] != "24" || got[3] != "1450" || got[4] != "10.10.0.1" {
		t.Fatalf("%s's lease: %v, want a /24 with MTU 1450 from 10.10.0.1", name, got)
	}
	m.con.run(t, fmt.Sprintf("echo %s > /www/index.html && httpd -p 80 -h /www && echo $t-UP", name), "UP", time.Minute)
	t.Logf("%s runs on %s with %s (%s)", name, h.name, m.ip, m.mac)
	return m
}

// renew has the guest's udhcpc renew its lease with SIGUSR1, and checks
// that the same lease came back, from the Network's first address, and
// returns what udhcpc logged meanwhile. udhcpc first sends a unicast
// REQUEST to the server identifier (RENEWING, which needs the server's
// ARP answer); with no answer to it, it broadcasts the REQUEST
// (REBINDING: SIGUSR1 leaves it 30 s of the lease, and it rebinds in the
// last 30 s). It also returns what the guest's kernel counted meanwhile.
func renew(t *testing.T, m *vm) (string, received) {
	t.Helper()
	before := receivedBy(t, m)
	mark := m.con.run(t, "echo $t-LINES $(wc -l < /tmp/udhcpc.log) $t-END", `LINES (\d+) \S+-END`, time.Minute)[1]
	from := len(m.con.output())
	m.con.send(t, "kill -USR1 $(cat /tmp/udhcpc.pid)")
	got := m.con.tryWaitFor(renewedRE, from, time.Minute)
	log := m.con.run(t, fmt.Sprintf("echo $t-LOG \"$(tail -n +$((%s + 1)) /tmp/udhcpc.log | tr '\\n' '|')\" $t-END", mark), `LOG (.*) \S+-END`, time.Minute)[1]
	if got == nil {
		t.Fatalf("%s's udhcpc did not renew; it logged: %s", m.name, log)
	}
	if got[1] != m.ip || got[2] != "24" || got[3] != "1450" || got[4] != "10.10.0.1" {
		t.Fatalf("%s's renewed lease: %v, want %s/24 with MTU 1450 from 10.10.0.1", m.name, got, m.ip)
	}
	after := receivedBy(t, m)
	n := received{after.delivered - before.delivered, after.read - before.read, after.noPort - before.noPort}
	t.Logf("%s renewed %s/%s from %s on %s; udhcpc: %s; its kernel: %+v", m.name, got[1], got[2], got[4], m.host.name, log, n)
	return log, n
}

// received is what a guest's kernel counted (/proc/net/snmp): the packets
// it delivered to a protocol, the UDP datagrams a program read, and those
// that found no socket.
type received struct{ delivered, read, noPort int }

func receivedBy(t *testing.T, m *vm) received {
	t.Helper()
	got := m.con.run(t, "echo $t-SNMP $(awk '/^Ip: [0-9]/{d=$10} /^Udp: [0-9]/{r=$2; n=$3} END{print d, r, n}' /proc/net/snmp) $t-END", `SNMP (\d+) (\d+) (\d+) \S+-END`, time.Minute)
	var n [3]int
	for i := range n {
		n[i], _ = strconv.Atoi(got[i+1])
	}
	return received{n[0], n[1], n[2]}
}

// renewByUnicast renews m's lease and checks the unicast REQUEST was
// answered (RENEWING).
//
// udhcpc can miss that answer though the guest got it: it sends the
// REQUEST from a second UDP socket, connected to the server, and closes it
// after the write. An answer that comes before the close goes to that
// socket (the kernel prefers a connected one) and is lost with it, so
// udhcpc broadcasts 2 s later. The counters tell this from an answer that
// did not come, or came late: one datagram had a socket and was never
// read. (The answer to the broadcast has no socket: udhcpc reads that one
// from a packet socket. A late answer has none either.) Only then does the
// guest renew again.
func renewByUnicast(t *testing.T, m *vm) {
	t.Helper()
	const tries = 3
	for range tries {
		log, n := renew(t, m)
		if !strings.Contains(log, "sending renew to server 10.10.0.1") {
			t.Fatalf("%s sent no unicast RENEWING request: %s", m.name, log)
		}
		if !strings.Contains(log, "broadcasting renew") {
			return
		}
		if n.read != 0 || n.delivered-n.noPort != 1 {
			neigh := m.con.run(t, "echo $t-NEIGH $(ip neigh show 10.10.0.1 dev eth0) $t-END", `NEIGH (.*) \S+-END`, time.Minute)[1]
			t.Fatalf("%s's unicast RENEWING request was not answered in time: %s; its kernel: %+v; its neighbour 10.10.0.1: %q (the hosts' dhcp-capture units logged the packets)", m.name, log, n, neigh)
		}
		t.Logf("%s got the answer to its unicast request, but udhcpc's sending socket took it; renewing again", m.name)
	}
	t.Fatalf("udhcpc on %s missed the answers to %d unicast requests in a row", m.name, tries)
}

// rebind renews m's lease while the answer to its unicast REQUEST cannot
// reach udhcpc, so udhcpc rebinds by broadcast (REBINDING: ciaddr set,
// no server identifier) and takes that answer on its packet socket. A
// routing trick cannot stop the unicast REQUEST (udhcpc's socket is bound
// to eth0, and the kernel takes an unroutable destination as on-link
// then), so a UDP socket connected from the guest's address, port 68, to
// the server identifier, port 67, takes the unicast answer instead: the
// kernel prefers it to udhcpc's unconnected one.
func rebind(t *testing.T, m *vm) {
	t.Helper()
	m.con.run(t, fmt.Sprintf("(sleep 60 | nc -u -p 68 -s %s 10.10.0.1 67 >/dev/null 2>&1 &) ; sleep 1; echo $t-HELD", m.ip), "HELD", time.Minute)
	defer m.con.run(t, "pkill -f 'nc -u -p 68'; echo $t-FREED", "FREED", time.Minute)
	log, _ := renew(t, m)
	if !strings.Contains(log, "sending renew to server 10.10.0.1") || !strings.Contains(log, "broadcasting renew") {
		t.Fatalf("%s's renewal was no broadcast REBINDING request after an unanswered RENEWING one: %s", m.name, log)
	}
}

// TestFabric: VMs on two hosts lease addresses by DHCP and reach each
// other over the fabric; two Networks with one CIDR are isolated; a guest
// renews and rebinds its lease, and cannot reach its host; a route
// reflector restart does not break running traffic; a live migration
// keeps the address, loses a bounded number of pings, and the old host's
// FDB entries go; an agent restart re-adopts its taps and guards under
// running traffic; a Fence of one Machine of a lost host removes its route
// everywhere and leaves the host's others alone, and its next epoch runs
// on that host with the Fence still standing.
// Each stage needs the ones before it.
func TestFabric(t *testing.T) {
	t.Cleanup(runEnds)
	a, b := dialHost(t, "hostA"), dialHost(t, "hostB")
	ctx := context.Background()
	c := central.Client
	stage := func(name string, fn func(t *testing.T)) {
		start := time.Now()
		ok := t.Run(name, fn)
		t.Logf("stage %s: %v after %s", name, map[bool]string{true: "PASS", false: "FAIL"}[ok], time.Since(start).Round(time.Millisecond))
		if !ok {
			t.FailNow()
		}
	}

	vnis := map[string]uint32{}
	stage("ControllerLeadsWithItsRBAC", func(t *testing.T) {
		for _, ns := range []string{"tenant", controller.DefaultNamespace} {
			if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
				t.Fatal(err)
			}
		}
		// The ServiceAccount is the plugin's registered provider identity,
		// and the controller acts as it, by name and UID.
		sa, err := central.InstallProvider(ctx, os.Getenv("ECTOBASE_E2E_RBAC"), controller.DefaultNamespace)
		if err != nil {
			t.Fatal(err)
		}
		dir, err := os.MkdirTemp("/tmp", "evpn-ctl-") // unix socket paths are short
		if err != nil {
			t.Fatal(err)
		}
		atEnd(func() { _ = os.RemoveAll(dir) })
		// The cell comes before the controller, which finds it in central.
		if err := cell.Publish(ctx); err != nil {
			t.Fatal(err)
		}
		// The controller is the reflector's originator from 127.0.0.2,
		// with the originators' password, GTSM and its default timers
		// (graceful restart 30 s, hold 9 s, keepalive 3 s).
		startController(t, os.Getenv("ECTOBASE_E2E_CONTROLLER"),
			"--kubeconfig="+kubeconfig(t, dir, "system:serviceaccount:"+sa.Namespace+":"+sa.Name, sa.UID), "--vni-range=10000-10099",
			"--router-id=10.255.255.1", "--bgp-local-address=127.0.0.2", "--rr=127.0.0.1",
			"--bgp-password-file="+os.Getenv("ECTOBASE_E2E_ORIGINATOR_PASSWORD_FILE"), "--ttl-security-hops=1",
			"--runtime-endpoint=unix://"+dir+"/rt.sock", "--resync-interval=2s",
			"--cell-certificate-dir="+cell.Provider, "--known-cells="+dir, "--known-cells-configmap=ectobase-providers/ectobase-evpn-known-cells")
		lease := &coordinationv1.Lease{}
		eventually(t, "the controller's Lease held", func() bool {
			return c.Get(ctx, client.ObjectKey{Namespace: controller.DefaultNamespace, Name: controller.LeaderElectionID}, lease) == nil &&
				lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity != ""
		})
		epoch := &evpnv1alpha1.FabricEpoch{}
		eventually(t, "the FabricEpoch raised by the leader", func() bool {
			return c.Get(ctx, client.ObjectKey{Namespace: controller.DefaultNamespace, Name: evpnv1alpha1.FabricEpochName}, epoch) == nil && epoch.Spec.Epoch >= 1
		})
		t.Logf("the controller leads as %s with leader token %d", *lease.Spec.HolderIdentity, epoch.Spec.Epoch)
		for _, n := range []string{"blue", "red"} {
			if err := c.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant", Name: n}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}); err != nil {
				t.Fatal(err)
			}
			nw := &evpnv1alpha1.Network{}
			eventually(t, n+" Ready", func() bool {
				return c.Get(ctx, client.ObjectKey{Namespace: "tenant", Name: n}, nw) == nil && meta.IsStatusConditionTrue(nw.Status.Conditions, evpnv1alpha1.ConditionReady)
			})
			vnis[n] = uint32(nw.Status.VNI)
		}
		if vnis["blue"] == vnis["red"] {
			t.Fatalf("blue and red have one VNI, %d", vnis["blue"])
		}
		t.Logf("blue has VNI %d, red %d", vnis["blue"], vnis["red"])
		for _, h := range []*host{a, b} {
			hostIs(t, h, "True")
		}
	})

	var m1, m2, m3, m4 *vm
	stage("OneNetworkAcrossHosts", func(t *testing.T) {
		m1, m2 = start(t, "tenant", "m1", "blue", a), start(t, "tenant", "m2", "blue", b)
		if !m1.con.ping(t, m2.ip) || !m2.con.ping(t, m1.ip) {
			t.Fatal("m1 and m2 do not reach each other across the hosts")
		}
		b.waitFDB(t, "m1's MAC at hostA", func(l []string) bool { return containsAny(l, m1.mac+" dev vx-") && containsAny(l, "dst "+a.vtep) })
		// The leader writes the backend's state with its token.
		var subjects evpnv1alpha1.FabricSubjectList
		epoch := &evpnv1alpha1.FabricEpoch{}
		if err := c.List(ctx, &subjects, client.InNamespace(controller.DefaultNamespace)); err != nil || len(subjects.Items) < 2 {
			t.Fatalf("FabricSubjects: %d, %v", len(subjects.Items), err)
		}
		if err := c.Get(ctx, client.ObjectKey{Namespace: controller.DefaultNamespace, Name: evpnv1alpha1.FabricEpochName}, epoch); err != nil {
			t.Fatal(err)
		}
		for _, s := range subjects.Items {
			if s.Spec.LeaderToken != epoch.Spec.Epoch {
				t.Fatalf("FabricSubject %s has leader token %d, want the FabricEpoch's %d", s.Name, s.Spec.LeaderToken, epoch.Spec.Epoch)
			}
		}
	})

	stage("OverlappingNetworksAreIsolated", func(t *testing.T) {
		// Two VMs on red, with blue's CIDR and so blue's addresses: each
		// Network reaches its own.
		m3, m4 = start(t, "tenant", "m3", "red", a), start(t, "tenant", "m4", "red", b)
		if m3.ip != m1.ip || m4.ip != m2.ip {
			t.Fatalf("red's addresses %s, %s; want blue's %s, %s (one CIDR)", m3.ip, m4.ip, m1.ip, m2.ip)
		}
		if got := m1.con.fetch(t, m2.ip); got != "m2" {
			t.Fatalf("m1 (blue) fetched %q from %s, want m2", got, m2.ip)
		}
		if got := m3.con.fetch(t, m4.ip); got != "m4" {
			t.Fatalf("m3 (red) fetched %q from %s, want m4", got, m4.ip)
		}
		if got := m2.con.fetch(t, m1.ip); got != "m1" {
			t.Fatalf("m2 (blue) fetched %q from %s, want m1", got, m1.ip)
		}
		if got := m4.con.fetch(t, m3.ip); got != "m3" {
			t.Fatalf("m4 (red) fetched %q from %s, want m3", got, m3.ip)
		}
	})

	stage("DHCPRenewAndRebind", func(t *testing.T) {
		renewByUnicast(t, m2)
		// The server identifier's MAC is the VNI's server MAC, the same on
		// every host.
		want := node.ServerMAC(vnis["blue"]).String()
		got := m2.con.run(t, "echo $t-NEIGH $(ip neigh show 10.10.0.1 dev eth0) $t-END", `NEIGH (.*) \S+-END`, time.Minute)
		if !strings.Contains(got[1], "lladdr "+want) {
			t.Fatalf("m2's neighbour 10.10.0.1: %q, want lladdr %s", got[1], want)
		}
		rebind(t, m2)
		// The guest kept its address and its peer.
		if !m2.con.ping(t, m1.ip) {
			t.Fatal("m2 lost m1 after renewing and rebinding")
		}
	})

	stage("GuestCannotReachItsHost", func(t *testing.T) {
		// m1 (on hostA) sends to every address of both hosts as if they
		// were on its link: to hostA's bridge MAC for hostA's, to hostB's
		// for hostB's. The bridge passes the frames up to hostA (its rx
		// counter rises), where its tc ingress drops them: no ping, no TCP
		// to the hosts' probes (which listen on every address), and
		// neither the server identifier answers a ping.
		br := "br-" + strconv.Itoa(int(vnis["blue"]))
		brA, brB := a.bridges(t)[br], b.bridges(t)[br]
		if brA.mac == "" || brB.mac == "" {
			t.Fatalf("no %s on hostA (%v) or hostB (%v)", br, brA, brB)
		}
		addrs := map[*host][]string{a: strings.Fields(os.Getenv("ECTOBASE_E2E_HOSTA_ADDRESSES")), b: strings.Fields(os.Getenv("ECTOBASE_E2E_HOSTB_ADDRESSES"))}
		if len(addrs[a]) == 0 || len(addrs[b]) == 0 {
			t.Fatal("ECTOBASE_E2E_HOSTA_ADDRESSES and ECTOBASE_E2E_HOSTB_ADDRESSES are not set")
		}
		// An address both hosts have (QEMU's user network) is hostA's here.
		type dest struct {
			h       *host
			ip, mac string
		}
		var dests []dest
		seen := map[string]bool{}
		for _, h := range []*host{a, b} {
			for _, ip := range addrs[h] {
				if !seen[ip] {
					seen[ip] = true
					dests = append(dests, dest{h, ip, map[*host]string{a: brA.mac, b: brB.mac}[h]})
				}
			}
		}
		var setup, undo []string
		for _, d := range dests {
			setup = append(setup, fmt.Sprintf("ip route add %s/32 dev eth0 && arp -i eth0 -s %s %s", d.ip, d.ip, d.mac))
			undo = append(undo, fmt.Sprintf("arp -i eth0 -d %s; ip route del %s/32 dev eth0", d.ip, d.ip))
		}
		m1.con.run(t, strings.Join(setup, " && ")+" && echo $t-SET", "SET", time.Minute)
		for _, d := range dests {
			t.Logf("m1 sends to %s's %s at %s as if on its link", d.h.name, d.ip, d.mac)
		}
		toA := 0
		for _, d := range dests {
			if d.h == a {
				toA++
			}
			if m1.con.ping(t, d.ip) {
				t.Errorf("m1 pings %s's address %s", d.h.name, d.ip)
			}
			got := m1.con.run(t, fmt.Sprintf("echo $t-TCP $(nc -w 3 %s 7104 </dev/null 2>/dev/null | wc -l) $t-END", d.ip), `TCP (\d+) \S+-END`, time.Minute)
			if got[1] != "0" {
				t.Errorf("m1 read %s lines from %s's probe at %s", got[1], d.h.name, d.ip)
			}
		}
		if m1.con.ping(t, "10.10.0.1") {
			t.Error("m1 pings the server identifier 10.10.0.1")
		}
		after := a.bridges(t)[br]
		t.Logf("hostA's %s passed up %d frames meanwhile, all dropped", br, after.rx-brA.rx)
		if after.rx-brA.rx < 3*toA {
			t.Errorf("hostA's %s passed up %d frames, want at least the %d pings to its addresses: the test sent them elsewhere", br, after.rx-brA.rx, 3*toA)
		}
		m1.con.run(t, strings.Join(undo, "; ")+"; echo $t-UNDONE", "UNDONE", time.Minute)
		if !m1.con.ping(t, m2.ip) {
			t.Fatal("m1 does not reach m2 any more")
		}
	})

	stage("RouteReflectorRestart", func(t *testing.T) {
		// The route reflector restarts while m1 pings m2: the hosts keep
		// their FDB, so the traffic goes on.
		wait := m1.con.pingInBackground(t, m2.ip, 100)
		begin := time.Now()
		if out, err := exec.Command("systemctl", "restart", "ectobase-evpn-rr").CombinedOutput(); err != nil {
			t.Fatalf("restarting the route reflector: %v: %s", err, out)
		}
		sent, got := wait()
		t.Logf("pings across a route reflector restart: %d of %d answered", got, sent)
		if sent-got > 2 {
			t.Fatalf("%d of %d pings lost across a route reflector restart", sent-got, sent)
		}
		b.waitFDB(t, "m1's MAC at hostA after the restart", func(l []string) bool { return containsAny(l, m1.mac+" dev vx-") && containsAny(l, "dst "+a.vtep) })
		a.waitFDB(t, "m2's MAC at hostB after the restart", func(l []string) bool { return containsAny(l, m2.mac+" dev vx-") && containsAny(l, "dst "+b.vtep) })
		t.Logf("the restart, the pings after it and the FDB checks took %s (the later stages' routes go through the restarted reflector)", time.Since(begin).Round(time.Millisecond))
	})

	stage("AgentRestart", func(t *testing.T) {
		// hostA's agent restarts while m2 pings m1 on hostA: the kernel's
		// devices outlive it, and the new agent re-adopts m1's tap and
		// guard (the same ifindex, its cls_bpf filters) instead of making
		// them again, so the traffic goes on.
		before := a.taps(t)
		name := m1.attached.GetDevice().GetTap().GetName() // the one its VM was created with
		if tp, ok := before[name]; !ok || tp.guards == 0 {
			t.Fatalf("hostA's taps %v: no guarded tap %s of m1", before, name)
		}
		wait := m2.con.pingInBackground(t, m1.ip, 100)
		begin := time.Now()
		oldPID, newPID := a.restartAgent(t)
		if oldPID == newPID {
			t.Fatalf("the agent's PID %s stayed: it did not restart", oldPID)
		}
		sent, got := wait()
		t.Logf("pings across an agent restart (PID %s, then %s): %d of %d answered", oldPID, newPID, got, sent)
		if sent-got > 2 {
			t.Fatalf("%d of %d pings lost across an agent restart", sent-got, sent)
		}
		after := a.taps(t)
		for name, was := range before {
			if now, ok := after[name]; !ok || now.ifindex != was.ifindex || now.guards != was.guards {
				t.Errorf("tap %s: %+v before the restart, %+v (present %v) after; want it re-adopted as it was", name, was, now, ok)
			}
		}
		b.waitFDB(t, "m1's MAC at hostA after hostA's agent restart", func(l []string) bool { return containsAny(l, m1.mac+" dev vx-") && containsAny(l, "dst "+a.vtep) })
		renewByUnicast(t, m1) // the restarted agent's DHCP server answers
		t.Logf("the restart and its checks took %s", time.Since(begin).Round(time.Millisecond))
	})

	stage("LiveMigration", func(t *testing.T) {
		// m1 migrates live to hostB at its second epoch while m2 pings it.
		e2 := grantFor(t, m1, second, runtimev1alpha1.GrantModeMigrationTarget)
		if string(e2.Status.Context) != string(m1.grant.Status.Context) {
			t.Fatalf("the target's context %s, want the source's %s", e2.Status.Context, m1.grant.Status.Context)
		}
		att2 := attach(t, m1, b, e2, target)
		if att2.GetMac() != m1.mac {
			t.Fatalf("the target's MAC %s, want the source's %s", att2.GetMac(), m1.mac)
		}
		ref2 := &machinev1alpha1.MachineRef{Id: unique("m1"), MachineId: m1.uid, Epoch: second}
		create(t, b, ref2, target, spec(att2, guestDisk(t)))
		b.wait(t, ref2.Id, "AWAITING_MIGRATION", isState(machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION))
		attempt := unique("attempt")
		prep, err := b.mr.PrepareMigration(ctx, &machinev1alpha1.PrepareMigrationRequest{Ref: ref2, AttemptId: attempt})
		if err != nil {
			t.Fatal(err)
		}
		bind(t, e2, b, att2)
		wait := m2.con.pingInBackground(t, m1.ip, 150)
		begin := time.Now()
		if _, err := a.mr.Migrate(ctx, &machinev1alpha1.MigrateRequest{Ref: m1.ref, TargetEndpoint: prep.GetEndpoint(), AttemptId: attempt}); err != nil {
			t.Fatal(err)
		}
		moved := a.wait(t, m1.ref.Id, "a terminal migration phase", func(m *machinev1alpha1.Machine) bool {
			p := m.GetMigration().GetPhase()
			return p == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED || p == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED || p == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED
		})
		if moved.GetMigration().GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
			t.Fatalf("the live migration: %v", moved.GetMigration())
		}
		succeeded := time.Now()
		t.Logf("the live migration succeeded after %s", succeeded.Sub(begin).Round(time.Millisecond))
		// Received paused (the runtime's paused receive), and not announced
		// (design §4.22.2, spec #57): the target's route stays at the
		// target's preference, so hostB still sends m1's MAC to hostA
		// until the promotion.
		b.wait(t, ref2.Id, "PAUSED", isState(machinev1alpha1.MachineState_MACHINE_STATE_PAUSED))
		b.waitFDB(t, "m1's MAC towards hostA before the promotion", func(l []string) bool {
			return containsAny(l, m1.mac+" dev vx-") && containsAny(l, "dst "+a.vtep)
		})
		// The switch-over in core's order (design §4.22.2, §4.24): the
		// lifecycle controller turns the target's grant Active and the
		// networkprovider promotes it (NetworkRuntime.Promote: the route
		// at the active preference), then the computelet promotes the
		// interface on the host, then the runtime resumes the guest.
		eventually(t, "the switch-over", func() bool {
			if cell.Get(ctx, client.ObjectKeyFromObject(e2), e2) != nil {
				return false
			}
			e2.Spec.Mode = runtimev1alpha1.GrantModeActive
			return cell.Update(ctx, e2) == nil
		})
		eventually(t, "the target promoted", func() bool {
			return cell.Get(ctx, client.ObjectKeyFromObject(e2), e2) == nil && e2.Status.PromotedEpoch == second
		})
		announced := time.Now()
		a.waitFDB(t, "m1's MAC towards hostB once the target's route is promoted", func(l []string) bool {
			return containsAny(l, m1.mac+" dev vx-") && containsAny(l, "dst "+b.vtep)
		})
		if _, err := b.nn.Promote(ctx, &networkpluginv1alpha1.PromoteRequest{AttachmentId: e2.BackendAttachmentID(), Subject: &corev1alpha1.NetworkSubject{MachineId: m1.uid, Interface: "eth0"}, Epoch: second}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.mr.Promote(ctx, &machinev1alpha1.PromoteRequest{Ref: ref2, AttemptId: attempt}); err != nil {
			t.Fatal(err)
		}
		b.wait(t, ref2.Id, "RUNNING", isState(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
		t.Logf("the switch-over: route promoted %s after SUCCEEDED, the guest running %s after it",
			announced.Sub(succeeded).Round(time.Millisecond), time.Since(succeeded).Round(time.Millisecond))
		if _, err := a.mr.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: m1.ref}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.nn.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: m1.grant.BackendAttachmentID(), Subject: &corev1alpha1.NetworkSubject{MachineId: m1.uid, Interface: "eth0"}, Epoch: first}); err != nil {
			t.Fatal(err)
		}
		if err := cell.Delete(ctx, m1.grant); err != nil {
			t.Fatal(err)
		}
		sent, got := wait()
		t.Logf("pings across the live migration: %d of %d answered", got, sent)
		if sent-got > 25 {
			t.Fatalf("%d of %d pings lost across the live migration, more than 5 s worth", sent-got, sent)
		}
		// No host keeps an entry of m1's MAC towards hostA: hostB runs it
		// (no VXLAN entry), hostA has none of blue left or one to hostB.
		b.waitFDB(t, "no entry of m1's MAC (it runs here now)", func(l []string) bool { return !containsAny(l, m1.mac) })
		a.waitFDB(t, "no entry of m1's MAC towards hostA", func(l []string) bool {
			for _, e := range l {
				if strings.Contains(e, m1.mac) && !strings.Contains(e, "dst "+b.vtep) {
					return false
				}
			}
			return true
		})
		m1.host, m1.ref = b, ref2
		m1.con = b.exec(t, ref2)
		if !m1.con.ping(t, m2.ip) || m1.con.run(t, "ip -4 -o addr show eth0 | grep -q "+m1.ip+"/24 && echo $t-KEPT", "KEPT", time.Minute) == nil {
			t.Fatal("m1 lost its address or its neighbour after the migration")
		}
		// hostB's agent serves the migrated guest's lease.
		renewByUnicast(t, m1)
	})

	var m5 *vm
	var fence *runtimev1alpha1.Fence
	stage("HostLostFence", func(t *testing.T) {
		// hostA is lost, though it and its agent still run: the Fence of m3's
		// first epoch cuts m3 off everywhere. m5, on hostA too, has no Fence, and
		// stays reachable.
		m5 = start(t, "tenant", "m5", "blue", a)
		b.waitFDB(t, "m3's and m5's MACs at hostA", func(l []string) bool {
			return containsAny(l, m3.mac+" dev vx-") && containsAny(l, m5.mac+" dev vx-") && containsAny(l, "dst "+a.vtep)
		})
		if !m4.con.ping(t, m3.ip) || !m2.con.ping(t, m5.ip) {
			t.Fatal("m4 does not reach m3, or m2 m5, before the Fence")
		}
		begin := time.Now()
		var err error
		if fence, err = cell.Fence(ctx, m3.delegated, first); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the Fence Enforced", func() bool {
			return cell.Get(ctx, client.ObjectKeyFromObject(fence), fence) == nil && runtimev1alpha1.Enforced(fence, controller.DefaultPlugin)
		})
		b.waitFDB(t, "no entry of m3's MAC", func(l []string) bool { return !containsAny(l, m3.mac) })
		t.Logf("the Fence was enforced and hostB had no entry of m3's MAC %s after it was created", time.Since(begin).Round(time.Millisecond))
		hostIs(t, a, "True")
		hostIs(t, b, "True")
		if m4.con.ping(t, m3.ip) {
			t.Fatal("m4 still reaches m3 after its Fence")
		}
		if !m2.con.ping(t, m5.ip) {
			t.Fatal("m2 does not reach m5 any more: m3's Fence cut off another Machine of the host")
		}
	})

	stage("RecoveryOnTheLostHost", func(t *testing.T) {
		// hostA was not lost after all, and let go of m3's first epoch. m3 recovers
		// back onto it at the second, which is routed at once, its Fence of the first
		// still standing.
		subj := &corev1alpha1.NetworkSubject{MachineId: m3.uid, Interface: "eth0"}
		if _, err := a.mr.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: m3.ref}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.nn.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: m3.grant.BackendAttachmentID(), Subject: subj, Epoch: first}); err != nil {
			t.Fatal(err)
		}
		e2 := grantFor(t, m3, second, runtimev1alpha1.GrantModeActive)
		att := attach(t, m3, a, e2, active)
		begin := time.Now()
		bind(t, e2, a, att)
		eventually(t, "m3's second epoch committed on hostA", func() bool {
			return cell.Get(ctx, client.ObjectKeyFromObject(e2), e2) == nil && e2.Status.CommittedEpoch == second
		})
		b.waitFDB(t, "m3's MAC at hostA again", func(l []string) bool {
			return containsAny(l, m3.mac+" dev vx-") && containsAny(l, "dst "+a.vtep)
		})
		hostIs(t, a, "True")
		t.Logf("m3's second epoch was routed %s after it was bound on hostA, its Fence still standing", time.Since(begin).Round(time.Millisecond))
		// The Fence goes too: nothing changes, and m3's first epoch stays fenced.
		if err := cell.Delete(ctx, fence); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the Fence gone", func() bool {
			return apierrors.IsNotFound(cell.Get(ctx, client.ObjectKeyFromObject(fence), &runtimev1alpha1.Fence{}))
		})
		if !m2.con.ping(t, m5.ip) {
			t.Fatal("m2 lost m5 after the Fence went")
		}
	})
}
