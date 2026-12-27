// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package endtoend

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"

	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

func unique(prefix string) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// The test's resources (VMs, attachments, consoles, the controller) are
// released when TestFabric ends, not when the stage that made them does:
// later stages use them. atEnd registers fn; TestFabric runs them in
// reverse.
var (
	endMu sync.Mutex
	ends  []func()
)

func atEnd(fn func()) {
	endMu.Lock()
	defer endMu.Unlock()
	ends = append(ends, fn)
}

func runEnds() {
	endMu.Lock()
	fns := ends
	ends = nil
	endMu.Unlock()
	for i := len(fns) - 1; i >= 0; i-- {
		fns[i]()
	}
}

// host is one hypervisor host: its VTEP address, MachineRuntime and
// NetworkPlugin, reached over forwarded sockets, and its probes.
type host struct {
	name, vtep string
	mr         machinev1alpha1.MachineRuntimeClient
	nn         networkpluginv1alpha1.NetworkPluginClient
}

// dialHost connects to the host the VM test names ECTOBASE_E2E_<NAME>.
func dialHost(t *testing.T, name string) *host {
	t.Helper()
	env := "ECTOBASE_E2E_" + strings.ToUpper(name)
	vtep, machine, network := os.Getenv(env), os.Getenv(env+"_MACHINE"), os.Getenv(env+"_NETWORK")
	if vtep == "" || machine == "" || network == "" {
		t.Skipf("%s, %s_MACHINE and %s_NETWORK are not set: run in the NixOS VM test (make test-vm)", env, env, env)
	}
	// WaitForReady: the forwarded sockets (socat) may drop a first
	// connection; a call waits for the next instead of failing.
	wait := grpc.WithDefaultCallOptions(grpc.WaitForReady(true))
	mc, err := socket.Dial("unix://"+machine, wait, bounded)
	if err != nil {
		t.Fatal(err)
	}
	nc, err := socket.Dial("unix://"+network, wait, bounded)
	if err != nil {
		t.Fatal(err)
	}
	atEnd(func() { _ = mc.Close(); _ = nc.Close() })
	return &host{name: name, vtep: vtep, mr: machinev1alpha1.NewMachineRuntimeClient(mc), nn: networkpluginv1alpha1.NewNetworkPluginClient(nc)}
}

// probe returns the lines a host's probe on port prints before "end"
// (nix/vmtest/e2e.py).
func (h *host) probe(t *testing.T, port string) []string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(h.vtep, port), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	var lines []string
	sc := bufio.NewScanner(conn)
	for sc.Scan() {
		if l := sc.Text(); l == "end" {
			return lines
		} else if l != "" {
			lines = append(lines, l)
		}
	}
	t.Fatalf("%s's probe on %s ended early: %v", h.name, port, sc.Err())
	return nil
}

// fdb returns the host's VXLAN FDB entries with a dst (bridge fdb show).
func (h *host) fdb(t *testing.T) []string { return h.probe(t, "7104") }

// bridge is a host's br-<vni>: its MAC and the frames it passed up to
// the host's stack (rx_packets), where the bridge's tc ingress drops them.
type bridge struct {
	mac string
	rx  int
}

// bridges returns the host's br-* devices by name.
func (h *host) bridges(t *testing.T) map[string]bridge {
	t.Helper()
	m := map[string]bridge{}
	for _, l := range h.probe(t, "7105") {
		f := strings.Fields(l)
		if len(f) != 3 {
			t.Fatalf("%s's bridge probe: %q", h.name, l)
		}
		rx, err := strconv.Atoi(f[2])
		if err != nil {
			t.Fatalf("%s's bridge probe: %q", h.name, l)
		}
		m[f[0]] = bridge{mac: f[1], rx: rx}
	}
	return m
}

// waitFDB waits until cond holds for h's FDB.
func (h *host) waitFDB(t *testing.T, what string, cond func(lines []string) bool) {
	t.Helper()
	var lines []string
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		if lines = h.fdb(t); cond(lines) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s's FDB: waited for %s; it has\n%s", h.name, what, strings.Join(lines, "\n"))
		}
	}
}

func containsAny(lines []string, s string) bool {
	for _, l := range lines {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

// console collects a Console session's output (the guest's serial console).
type console struct {
	stream machinev1alpha1.MachineRuntime_ConsoleClient
	mu     sync.Mutex
	out    strings.Builder
}

func (h *host) exec(t *testing.T, ref *machinev1alpha1.MachineRef) *console {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	atEnd(cancel)
	stream, err := h.mr.Console(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&machinev1alpha1.ConsoleRequest{Input: &machinev1alpha1.ConsoleRequest_Start{Start: &machinev1alpha1.ConsoleStart{Ref: ref}}}); err != nil {
		t.Fatal(err)
	}
	c := &console{stream: stream}
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				return
			}
			c.mu.Lock()
			c.out.Write(resp.GetStdout())
			c.mu.Unlock()
		}
	}()
	return c
}

func (c *console) output() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.out.String()
}

func (c *console) send(t *testing.T, line string) {
	t.Helper()
	if err := c.stream.Send(&machinev1alpha1.ConsoleRequest{Input: &machinev1alpha1.ConsoleRequest_Stdin{Stdin: []byte(line + "\n")}}); err != nil {
		t.Fatal(err)
	}
}

// waitFor waits for re in the output after offset from, and returns its
// submatches.
func (c *console) waitFor(t *testing.T, re *regexp.Regexp, from int, timeout time.Duration) []string {
	t.Helper()
	for deadline := time.Now().Add(timeout); ; time.Sleep(200 * time.Millisecond) {
		out := c.output()
		if m := re.FindStringSubmatch(out[from:]); m != nil {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("waited for %s on the console; got:\n%s", re, out[from:])
		}
	}
}

// tryWaitFor is waitFor that returns nil on a timeout.
func (c *console) tryWaitFor(re *regexp.Regexp, from int, timeout time.Duration) []string {
	for deadline := time.Now().Add(timeout); ; time.Sleep(200 * time.Millisecond) {
		if m := re.FindStringSubmatch(c.output()[from:]); m != nil {
			return m
		}
		if time.Now().After(deadline) {
			return nil
		}
	}
}

// run sends a command that ends by echoing "$t-<result>": the tag is in a
// shell variable, so the console's echo of the command never matches.
func (c *console) run(t *testing.T, cmd string, result string, timeout time.Duration) []string {
	t.Helper()
	tag := unique("T")
	from := len(c.output())
	c.send(t, "t="+tag+"; "+cmd)
	return c.waitFor(t, regexp.MustCompile(regexp.QuoteMeta(tag)+"-"+result), from, timeout)
}

// ping reports whether the guest reaches ip.
func (c *console) ping(t *testing.T, ip string) bool {
	t.Helper()
	m := c.run(t, fmt.Sprintf("ping -c 3 -W 2 %s >/dev/null 2>&1 && echo $t-OK || echo $t-FAIL", ip), "(OK|FAIL)", time.Minute)
	return m[1] == "OK"
}

// fetch returns what http://ip/ serves (the guest's name), or "".
func (c *console) fetch(t *testing.T, ip string) string {
	t.Helper()
	m := c.run(t, fmt.Sprintf("echo $t-GOT \"$(wget -qO- -T 3 http://%s/ 2>/dev/null)\" $t-END", ip), `GOT (\S*) \S+-END`, time.Minute)
	return m[1]
}

// pingInBackground starts count pings at 0.2 s to ip and waits until one
// was answered; the returned function waits for them all and returns how
// many were answered.
func (c *console) pingInBackground(t *testing.T, ip string, count int) func() (sent, got int) {
	t.Helper()
	tag := unique("L")
	from := len(c.output())
	c.send(t, fmt.Sprintf("t=%s; (ping -i 0.2 -W 1 -c %d %s > /tmp/$t 2>&1; echo $t-DONE $(grep transmitted /tmp/$t)) & "+
		"until grep -q 'bytes from' /tmp/$t 2>/dev/null; do sleep 0.1; done; echo $t-ANSWERED", tag, count, ip))
	// The first ping answered: the traffic runs before the caller disturbs it.
	c.waitFor(t, regexp.MustCompile(regexp.QuoteMeta(tag)+`-ANSWERED`), from, 30*time.Second)
	return func() (int, int) {
		m := c.waitFor(t, regexp.MustCompile(regexp.QuoteMeta(tag)+`-DONE (\d+) packets transmitted, (\d+) packets received`), from, time.Duration(count)*time.Second)
		sent, _ := strconv.Atoi(m[1])
		got, _ := strconv.Atoi(m[2])
		return sent, got
	}
}

// central is central, in-process, and cell the hosts' cell.
var (
	central *centraltest.Central
	cell    *centraltest.Site
)

// first is the epoch of a Machine's first run in the cell, and second of its next. Its
// assignment is of base.
const (
	base   = 5
	first  = base + 1
	second = base + 2
)

// vm is a Machine with one interface on a Network.
type vm struct {
	name, uid string
	host      *host
	ref       *machinev1alpha1.MachineRef
	// delegated is its grant in central, grant that of its run in the cell.
	delegated, grant *runtimev1alpha1.NetworkAttachment
	attached         *networkpluginv1alpha1.AttachResponse
	con              *console
	ip, mac          string
}

// newVM creates the Machine ns/name on network in central, which delegates it to the
// cell, and waits until the provider took that.
func newVM(t *testing.T, ns, name, network string, h *host) *vm {
	t.Helper()
	ctx := context.Background()
	m, err := central.CreateMachine(ctx, ns, name, network)
	if err != nil {
		t.Fatal(err)
	}
	g, err := cell.Delegate(ctx, m, base)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, g.Name+" Delegated", func() bool {
		ok, err := cell.Deliver(ctx, g)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	})
	return &vm{name: name, uid: string(m.UID), host: h, delegated: g}
}

// grantFor creates, as the cell's lifecycle controller does, the
// NetworkAttachment of m's run at epoch, and waits until the provider
// made it Ready.
func grantFor(t *testing.T, m *vm, epoch int64, mode runtimev1alpha1.GrantMode) *runtimev1alpha1.NetworkAttachment {
	t.Helper()
	ctx := context.Background()
	na, err := cell.Run(ctx, m.delegated, epoch, mode)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, na.Name+" Ready", func() bool {
		return cell.Get(ctx, client.ObjectKeyFromObject(na), na) == nil && na.Status.Phase == runtimev1alpha1.GrantPhaseReady
	})
	return na
}

// bind reports that na was plumbed on h, with the binding its Attach
// answered, as h's computelet does, and waits until the provider
// committed it.
func bind(t *testing.T, na *runtimev1alpha1.NetworkAttachment, h *host, att *networkpluginv1alpha1.AttachResponse) {
	t.Helper()
	ctx := context.Background()
	if err := cell.Bind(ctx, na, h.name, att.GetBinding()); err != nil {
		t.Fatal(err)
	}
	eventually(t, na.Name+" committed", func() bool {
		return cell.Get(ctx, client.ObjectKeyFromObject(na), na) == nil && na.Status.CommittedEpoch == na.Spec.Epoch
	})
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); !cond(); time.Sleep(250 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// bounded gives every unary call without a deadline one of two minutes:
// WaitForReady would otherwise wait for a broken forward forever.
var bounded = grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
	}
	return invoke(ctx, method, req, reply, cc, opts...)
})

// kubeconfig writes a kubeconfig of central that acts as user with uid,
// in dir.
func kubeconfig(t *testing.T, dir, user string, uid types.UID) string {
	t.Helper()
	cfg := central.Config
	kc := clientcmdapi.NewConfig()
	kc.Clusters["central"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	kc.AuthInfos["controller"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken, Impersonate: user, ImpersonateUID: string(uid)}
	kc.Contexts["central"] = &clientcmdapi.Context{Cluster: "central", AuthInfo: "controller"}
	kc.CurrentContext = "central"
	p := filepath.Join(dir, "kubeconfig")
	if err := clientcmd.WriteToFile(*kc, p); err != nil {
		t.Fatal(err)
	}
	return p
}

// startController runs the controller binary with args, its output to
// the test's log, and stops it (SIGTERM, then SIGKILL after 30 s) when
// the test ends.
func startController(t *testing.T, bin string, args ...string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	atEnd(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			fmt.Fprintf(os.Stderr, "the controller exited: %v\n", err)
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			fmt.Fprintf(os.Stderr, "the controller was killed: %v\n", <-done)
		}
	})
}

// tap is one of a host's agent taps: its ifindex and how many cls_bpf
// filters (its guard) its tc ingress has.
type tap struct {
	ifindex string
	guards  int
}

// taps returns the host's ecto* taps by name (nix/vmtest/e2e.py's probe).
func (h *host) taps(t *testing.T) map[string]tap {
	t.Helper()
	m := map[string]tap{}
	for _, l := range h.probe(t, "7106") {
		f := strings.Fields(l)
		if len(f) != 3 {
			t.Fatalf("%s's tap probe: %q", h.name, l)
		}
		n, err := strconv.Atoi(f[2])
		if err != nil {
			t.Fatalf("%s's tap probe: %q", h.name, l)
		}
		m[f[0]] = tap{ifindex: f[1], guards: n}
	}
	return m
}

// restartAgent restarts the host's agent unit and returns its main PIDs
// before and after.
func (h *host) restartAgent(t *testing.T) (before, after string) {
	t.Helper()
	l := h.probe(t, "7107")
	if len(l) != 1 || len(strings.Fields(l[0])) != 3 || strings.Fields(l[0])[2] != "active" {
		t.Fatalf("%s's agent restart: %q, want the PIDs before and after, and active", h.name, l)
	}
	f := strings.Fields(l[0])
	return f[0], f[1]
}
