// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package node is the evpn host agent's NetworkPlugin (node tier, through
// eri/subject): Attach plumbs a tap on its VNI's bridge and serves the
// attachment's lease by DHCP on it; Detach removes them, and the VNI's
// devices with its last attachment; Promote is bookkeeping (the fabric
// flips at the backend), except that a promoted attachment's MAC stops
// getting fabric FDB entries here. Attach answers the binding the backend
// originates (evpncontext.Binding): the host's VTEP address and the
// interface's MAC, both fixed for the attachment's life.
package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-evpn/internal/identity"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
)

// The node's Identity as a network plugin (core's network plugins): its
// typed attributes and device kinds.
const (
	// AttributeFabric is the attribute naming the host's fabric: the ComputeCells'
	// label evpn.ectobase.dev/fabric (api/v1alpha1.LabelFabric, not imported
	// here to keep the agent free of Kubernetes packages).
	AttributeFabric = "evpn.ectobase.dev/fabric"
	// DefaultFabric is the fabric of an agent that names none, the
	// controller's default.
	DefaultFabric = "default"
)

// ValidFabric checks a fabric: advertised as a string attribute, it is
// non-empty, has no typed prefix (int:, bool:, version:) and has at most
// capability.MaxValueLength characters.
func ValidFabric(fabric string) error {
	if v, err := capability.ParseValue(fabric); fabric == "" || err != nil || v.String == nil {
		return fmt.Errorf("fabric %q: want a plain string of 1 to %d characters", fabric, capability.MaxValueLength)
	}
	return nil
}

// Config configures a Node.
type Config struct {
	// VTEP is the host's VXLAN source address and fabric identity.
	// Required.
	VTEP netip.Addr
	// StateDir holds node.json. Required.
	StateDir string
	// TapQueues is the queue pairs of every tap (the Attach request names
	// none). Default 1.
	TapQueues int
	// Dataplane plumbs the kernel. Required.
	Dataplane dataplane.Dataplane
	// DHCP serves a lease on a tap. Default dhcpd.Serve. A server with a
	// Done() <-chan struct{} method (dhcpd.Server) that is closed has died
	// and is started again.
	DHCP func(tap string, l dhcpd.Lease, log *slog.Logger) (io.Closer, error)
	// Fabric is the fabric the host is on: the AttributeFabric attribute
	// it advertises, which network classes select by. A plain string (no
	// typed prefix), at most capability.MaxValueLength characters. Default
	// DefaultFabric.
	Fabric string
	// BootID names the host's present boot. Default the kernel's.
	BootID func() (string, error)
	Log    *slog.Logger
}

// Node is the NetworkPlugin server.
type Node struct {
	networkpluginv1alpha1.UnimplementedNetworkPluginServer
	identity identity.Server
	cfg      Config

	mu    sync.Mutex
	state *State
	dhcp  map[string]io.Closer
	// busy are the taps of no attachment that the last sweep left, as a VM
	// has them open: each is logged once.
	busy map[string]bool
	// waits are the attachments refused because another network has their VNI's
	// bridge, each with what was logged of it.
	waits map[string]string
	// changed is called, without mu, after the local attachments changed;
	// it is set and read under mu.
	changed func()
}

// TapName is an attachment's tap: ecto and 11 hex digits of its id's
// SHA-256 (15 bytes, the interface name limit).
func TapName(attachmentID string) string {
	sum := sha256.Sum256([]byte(attachmentID))
	return dataplane.TapPrefix + hex.EncodeToString(sum[:])[:11]
}

// New restores the agent's state and re-adopts what it plumbed: each
// attachment's VNI devices, tap and DHCP server; taps and VNI devices of
// no attachment are removed. An attachment it cannot plumb, or a sweep
// that fails, is logged and stops nothing: the other attachments are
// served, and Repair (the agent, every interval) plumbs it again. Only a
// state it cannot read, or another VTEP, refuses to start.
//
// After a reboot of the host it starts with an empty state (sinceBoot): it makes
// a device only once core asks for it with an Attach.
func New(cfg Config) (*Node, error) {
	if !cfg.VTEP.Is4() || cfg.StateDir == "" || cfg.Dataplane == nil {
		return nil, errors.New("node: an IPv4 VTEP, StateDir and Dataplane are required")
	}
	if cfg.TapQueues < 1 {
		cfg.TapQueues = 1
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.Fabric == "" {
		cfg.Fabric = DefaultFabric
	}
	if err := ValidFabric(cfg.Fabric); err != nil {
		return nil, fmt.Errorf("node: %w", err)
	}
	if cfg.BootID == nil {
		cfg.BootID = bootID
	}
	if cfg.DHCP == nil {
		cfg.DHCP = func(tap string, l dhcpd.Lease, log *slog.Logger) (io.Closer, error) { return dhcpd.Serve(tap, l, log) }
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, err
	}
	st, err := loadState(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	if err := removeTemporary(cfg.StateDir); err != nil {
		cfg.Log.Error("removing what an interrupted write of node.json left", "error", err)
	}
	if _, err := st.tracker(); err != nil {
		return nil, fmt.Errorf("node.json: %w", err)
	}
	st = sinceBoot(cfg, st)
	n := &Node{
		cfg: cfg, state: st, dhcp: map[string]io.Closer{}, waits: map[string]string{}, changed: func() {},
		identity: identity.Server{
			Services: []string{networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName},
			// The plugin's device kinds and typed attributes: it plumbs tap
			// devices on its fabric. An Attach may be repeated: an attachment
			// and a detached id's tombstone are in node.json before either is
			// answered.
			Capabilities: map[string]string{
				capability.DeviceKinds: corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String(),
				capability.SafeRetry:   capability.SafeRetryAttach,
				AttributeFabric:        cfg.Fabric,
			},
		},
	}
	if st.VTEP != "" && st.VTEP != cfg.VTEP.String() && len(st.Attachments) > 0 {
		return nil, fmt.Errorf("node.json holds %d attachments plumbed with VTEP %s: VTEP %s would change their binding, which stays for an attachment's life (ERI §7.6); detach them first", len(st.Attachments), st.VTEP, cfg.VTEP)
	}
	ensured := map[uint32]bool{}
	for _, id := range slices.Sorted(maps.Keys(st.Attachments)) {
		if err := n.plumb(st.Attachments[id], ensured); err != nil {
			cfg.Log.Error("re-adopting an attachment failed; it is retried", "attachment", id, "error", err)
		}
	}
	if err := n.sweep(); err != nil {
		cfg.Log.Error("removing devices of no attachment", "error", err)
	}
	return n, nil
}

// sinceBoot returns the state to start with: st, or an empty one if the host was
// rebooted since st was written. No device, no VM and no call under way survives
// a reboot, and core names what it lets go of by its id, which Detach takes for
// unknown ids too. So nothing of st is needed any more.
//
// A restart of the agent alone, as for an update, must lose nothing. So st is
// kept in every doubt: the boot id cannot be read, st has none (an earlier
// version wrote it), or the host still has a device of the agent.
func sinceBoot(cfg Config, st *State) *State {
	boot, err := cfg.BootID()
	if err == nil && boot == "" {
		err = errors.New("it is empty")
	}
	if err != nil {
		cfg.Log.Error("reading the host's boot id: keeping what node.json has", "error", err)
		return st
	}
	if st.Boot == boot {
		return st
	}
	log := cfg.Log.With("recorded", st.Boot, "present", boot, "attachments", len(st.Attachments), "released", len(st.Released))
	next := newState()
	if st.Boot == "" {
		next = st.clone()
	} else if taps, vnis, err := devices(cfg.Dataplane); err != nil || len(taps)+len(vnis) > 0 {
		log.Error("node.json is of another boot of the host, but the agent's devices are not known to be gone, as they are after a reboot: keeping what node.json has; find out why the boot id changed", "taps", taps, "vnis", vnis, "error", err)
		next = st.clone()
	} else {
		log.Info("the host was rebooted: starting without what node.json has of the earlier boot")
	}
	next.Boot = boot
	if err := next.save(cfg.StateDir); err != nil {
		log.Error("saving node.json; the next change saves it", "error", err)
	}
	return next
}

// devices are the agent's devices on the host.
func devices(dp dataplane.Dataplane) (taps []string, vnis []uint32, err error) {
	if taps, err = dp.Taps(); err == nil {
		vnis, err = dp.VNIs()
	}
	return taps, vnis, err
}

// OnChange sets the function called after the local attachments changed.
// It may be set while the Node serves.
func (n *Node) OnChange(fn func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.changed = fn
}

// notify calls the OnChange function. Called without mu.
func (n *Node) notify() {
	n.mu.Lock()
	fn := n.changed
	n.mu.Unlock()
	fn()
}

// Repair plumbs every attachment again: the attachments whose plumbing
// failed (at New, or in an Attach), and the others too, so that a guard,
// clsact qdisc or isolating sysctl someone removed while the agent ran is
// back (EnsureVNI and EnsureTap are idempotent, and the guard's filter is
// replaced atomically). Each VNI's devices are ensured once per Repair. A
// DHCP server that died is started again. Then it sweeps, so that a tap a VM
// still had open at the last sweep goes once it is closed. It returns what
// still fails.
//
// Each pass is a few netlink requests and sysctl writes per attachment and
// per VNI: reading the state to compare it first would cost about as much.
func (n *Node) Repair() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	var errs []error
	ensured := map[uint32]bool{}
	for _, id := range slices.Sorted(maps.Keys(n.state.Attachments)) {
		if err := n.plumb(n.state.Attachments[id], ensured); err != nil {
			errs = append(errs, fmt.Errorf("attachment %s: %w", id, err))
		}
	}
	errs = append(errs, n.sweep())
	return errors.Join(errs...)
}

// alive reports whether a DHCP server runs: it exists, and has not died
// (a server without Done is taken as running).
func alive(c io.Closer) bool {
	if c == nil {
		return false
	}
	d, ok := c.(interface{ Done() <-chan struct{} })
	if !ok {
		return true
	}
	select {
	case <-d.Done():
		return false
	default:
		return true
	}
}

// Register installs the node and its Identity on s.
func (n *Node) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &n.identity)
	networkpluginv1alpha1.RegisterNetworkPluginServer(s, n)
}

// Close stops the DHCP servers; the taps and devices stay.
func (n *Node) Close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id, c := range n.dhcp {
		_ = c.Close()
		delete(n.dhcp, id)
	}
}

// Locals returns the local attachments by VNI, for the FDB.
func (n *Node) Locals() map[uint32][]dataplane.Local {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[uint32][]dataplane.Local{}
	for _, a := range n.state.Attachments {
		out[a.Context.VNI] = append(out[a.Context.VNI], dataplane.Local{MAC: a.Context.MAC, Tap: a.Tap, Active: a.Active, Epoch: uint32(a.Epoch)})
	}
	return out
}

// ServerMAC is the MAC of a VNI's DHCP server (dhcpd.Lease.ServerMAC):
// locally administered, unicast, 0a:ec:00 and the VNI, the same on every
// host, so a migrated guest's ARP entry of the server stays right.
func ServerMAC(vni uint32) net.HardwareAddr {
	return net.HardwareAddr{0x0a, 0xec, 0, byte(vni >> 16), byte(vni >> 8), byte(vni)}
}

// lease is a's DHCP lease.
func lease(a Attachment) (dhcpd.Lease, error) {
	hw, err := net.ParseMAC(a.Context.MAC)
	if err != nil {
		return dhcpd.Lease{}, err
	}
	prefix, err := a.Context.Prefix()
	if err != nil {
		return dhcpd.Lease{}, err
	}
	return dhcpd.Lease{MAC: hw, Prefix: prefix, MTU: uint16(a.Context.MTU), ServerMAC: ServerMAC(a.Context.VNI)}, nil
}

// plumb makes the VNI devices, tap and DHCP server of attachment a
// exist. Idempotent. ensured, when not nil, holds the VNIs whose devices
// this pass ensured already (Repair, New): they are not ensured again.
// Called with mu held.
func (n *Node) plumb(a Attachment, ensured map[uint32]bool) error {
	l, err := lease(a)
	if err != nil {
		return err
	}
	dp := n.cfg.Dataplane
	if !ensured[a.Context.VNI] {
		if err := dp.EnsureVNI(a.Context.VNI, a.Context.Network, n.cfg.VTEP, a.Context.MTU); err != nil {
			return err
		}
		if ensured != nil {
			ensured[a.Context.VNI] = true
		}
	}
	if err := dp.EnsureTap(dataplane.Tap{
		Name: a.Tap, VNI: a.Context.VNI, MTU: a.Context.MTU, Queues: a.Queues,
		Guard: dataplane.Guard{MAC: l.MAC, IP: l.Prefix.Addr(), ServerMAC: ServerMAC(a.Context.VNI), ServerIP: l.ServerID()},
	}); err != nil {
		return err
	}
	if old, ok := n.dhcp[a.Tap]; ok {
		if alive(old) {
			return nil
		}
		n.cfg.Log.Error("the DHCP server of a tap died; starting it again", "tap", a.Tap)
		_ = old.Close()
		delete(n.dhcp, a.Tap)
	}
	s, err := n.cfg.DHCP(a.Tap, l, n.cfg.Log)
	if err != nil {
		return fmt.Errorf("DHCP on %s: %w", a.Tap, err)
	}
	n.dhcp[a.Tap] = s
	return nil
}

// sweep removes taps and VNI devices no attachment has. A tap a VM still
// has open is left, with its VNI's devices, and logged as an error, once:
// deleting it would cut a running guest off. It goes with the first sweep
// after it is closed. While a tap cannot be read, no VNI's devices go, as it
// may be open and in any of them. Called with mu held (New: before the node
// serves), so an Attach is either not begun, or recorded and plumbed.
func (n *Node) sweep() error {
	dp := n.cfg.Dataplane
	taps, err := dp.Taps()
	if err != nil {
		return err
	}
	vnis, err := dp.VNIs()
	if err != nil {
		return err
	}
	usedTaps, usedVNIs, busyTaps, unread := map[string]bool{}, map[uint32]bool{}, map[string]bool{}, false
	for _, a := range n.state.Attachments {
		usedTaps[a.Tap], usedVNIs[a.Context.VNI] = true, true
	}
	var errs []error
	for _, t := range taps {
		if usedTaps[t] {
			continue
		}
		vni, busy, err := dp.TapInUse(t)
		if err != nil {
			errs = append(errs, fmt.Errorf("tap %s: %w", t, err))
			unread = true
			continue
		}
		if busy {
			if !n.busy[t] {
				n.cfg.Log.Error("a tap of no attachment is in use by a VM: leaving it and its VNI's devices; its guest may be one this host no longer knows (node.json lost or replaced): stop that VM, or Attach its interface again", "tap", t, "vni", vni)
			}
			busyTaps[t] = true
			if vni != 0 {
				usedVNIs[vni] = true
			}
			continue
		}
		n.cfg.Log.Info("removing a tap of no attachment", "tap", t)
		errs = append(errs, dp.DeleteTap(t))
	}
	n.busy = busyTaps
	for _, v := range vnis {
		if !usedVNIs[v] && !unread {
			n.cfg.Log.Info("removing the devices of a VNI with no attachment", "vni", v)
			errs = append(errs, dp.DeleteVNI(v))
		}
	}
	return errors.Join(errs...)
}

func grantMode(m corev1alpha1.GrantMode) (subject.Mode, error) {
	switch m {
	case corev1alpha1.GrantMode_GRANT_MODE_ACTIVE:
		return subject.Active, nil
	case corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		return subject.MigrationTarget, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "grant mode %v is not allowed", m)
	}
}

func subjectKey(s *corev1alpha1.NetworkSubject) (string, error) {
	if s.GetMachineId() == "" || s.GetInterface() == "" {
		return "", status.Error(codes.InvalidArgument, "the subject needs a machine_id and an interface")
	}
	return s.GetMachineId() + "/" + s.GetInterface(), nil
}

// commit runs fn on a copy of the state and its tracker and saves the copy
// when fn succeeded and changed it. Called with mu held.
func (n *Node) commit(fn func(*State, *subject.Tracker) error) error {
	next := n.state.clone()
	t, err := next.tracker()
	if err != nil {
		return status.Errorf(codes.Internal, "node.json: %v", err)
	}
	if err := fn(next, t); err != nil {
		return err
	}
	next.VTEP = n.cfg.VTEP.String()
	next.Subjects = map[string]subject.SubjectState{}
	for _, k := range t.SubjectIDs() {
		if s, ok := t.Snapshot(k); ok {
			next.Subjects[k] = s
		}
	}
	if next.equal(n.state) {
		return nil // a repeated verb: nothing to write
	}
	if err := next.save(n.cfg.StateDir); err != nil {
		return status.Errorf(codes.Unavailable, "saving node.json: %v", err)
	}
	n.state = next
	return nil
}

func (n *Node) response(a Attachment) *networkpluginv1alpha1.AttachResponse {
	return &networkpluginv1alpha1.AttachResponse{
		Device:  &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: a.Tap, Queues: uint32(a.Queues)}}},
		Mac:     a.Context.MAC,
		Mtu:     a.Context.MTU,
		Binding: evpncontext.Binding{VTEP: n.cfg.VTEP, MAC: a.Context.MAC}.Encode(),
	}
}

// bridgeTaken is why want cannot have its VNI's bridge now, "" if it can: another
// network's interface is still on it. The controller gives a VNI to another Network as
// soon as the first is deleted, and this host may have an interface of that one yet, as
// after it was cut off for a while. On one bridge the two would reach each other.
//
// The bridge itself says whose it is, so that holds also for a tap that node.json lost.
// Called with mu held.
func (n *Node) bridgeTaken(st *State, want Attachment) (string, error) {
	for _, id := range slices.Sorted(maps.Keys(st.Attachments)) {
		if o := st.Attachments[id]; o.Context.VNI == want.Context.VNI && o.Context.Network != want.Context.Network {
			return fmt.Sprintf("attachment %s of subject %s/%s is on network %q", id, o.MachineID, o.Interface, o.Context.Network), nil
		}
	}
	of, exists, err := n.cfg.Dataplane.NetworkOf(want.Context.VNI)
	if err != nil {
		return "", status.Errorf(codes.Unavailable, "reading whose the bridge of VNI %d is: %v", want.Context.VNI, err)
	}
	if exists && of != want.Context.Network {
		return fmt.Sprintf("the bridge is there for network %q", of), nil
	}
	return "", nil
}

// Attach plumbs a tap for the attachment: only DEVICE_KIND_TAP. A MAC
// another subject's local attachment uses on the VNI is CONFLICT. So is a VNI whose
// bridge another network still has here (bridgeTaken): core repeats the Attach, and it is
// taken once that network's last interface is gone.
func (n *Node) Attach(_ context.Context, req *networkpluginv1alpha1.AttachRequest) (*networkpluginv1alpha1.AttachResponse, error) {
	id := req.GetAttachmentId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "Attach needs an attachment_id")
	}
	key, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	if !slices.Contains(req.GetAcceptedDeviceKinds(), corev1alpha1.DeviceKind_DEVICE_KIND_TAP) {
		return nil, eristatus.Unsupported("the evpn agent plumbs tap devices only; accepted kinds are %v", req.GetAcceptedDeviceKinds())
	}
	gctx, err := evpncontext.Decode(req.GetContext())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	want := Attachment{
		MachineID: req.GetSubject().GetMachineId(), Interface: req.GetSubject().GetInterface(), Epoch: req.GetEpoch(),
		Active: mode == subject.Active, Context: gctx, RequestContext: req.GetContext(),
		Tap: TapName(id), Queues: n.cfg.TapQueues,
	}
	n.mu.Lock()
	var a Attachment
	err = n.commit(func(st *State, t *subject.Tracker) error {
		if old, ok := st.Attachments[id]; ok && (old.MachineID != want.MachineID || old.Interface != want.Interface) {
			return eristatus.Conflict("attachment %s already exists for another subject", id)
		}
		for other, o := range st.Attachments {
			if other != id && o.Tap == want.Tap {
				return eristatus.Conflict("attachment %s would get tap %s, which attachment %s has (their ids hash alike)", id, want.Tap, other)
			}
		}
		if err := t.Acquire(key, id, req.GetEpoch(), mode); err != nil {
			return err
		}
		if old, ok := st.Attachments[id]; ok {
			if old.Epoch != want.Epoch || string(old.RequestContext) != string(want.RequestContext) {
				return eristatus.Conflict("attachment %s already exists with a different epoch or context", id)
			}
			a = old
			return nil
		}
		if want.Context.Network == "" {
			return status.Error(codes.InvalidArgument, "the context names no network: it is of a controller from before the agent's version")
		}
		taken, err := n.bridgeTaken(st, want)
		if err != nil {
			return err
		}
		if taken != "" {
			if n.waits[id] != taken {
				n.waits[id] = taken
				n.cfg.Log.Warn("an interface waits: another network still has its VNI's bridge on this host", "attachment", id, "subject", key, "network", want.Context.Network, "vni", want.Context.VNI, "taken", taken)
			}
			// Whose it is stands in the log alone: the Machine's owner reads this.
			return eristatus.Conflict("another network still uses VNI %d on this host: the interface waits until that is gone (the evpn agent's log names it)", want.Context.VNI)
		}
		for other, o := range st.Attachments {
			if o.Context.VNI == want.Context.VNI && (o.MachineID != want.MachineID || o.Interface != want.Interface) && o.Context.MAC == want.Context.MAC {
				return eristatus.Conflict("mac %s is in use on VNI %d by attachment %s of subject %s/%s", want.Context.MAC, want.Context.VNI, other, o.MachineID, o.Interface)
			}
		}
		a = want
		st.Attachments[id] = want
		return nil
	})
	if err == nil {
		delete(n.waits, id)
		if perr := n.plumb(a, nil); perr != nil {
			err = status.Errorf(codes.Unavailable, "plumbing attachment %s: %v", id, perr)
		}
	}
	n.mu.Unlock()
	if err != nil {
		return nil, err
	}
	n.notify()
	return n.response(a), nil
}

// Promote switches a migration target to active.
func (n *Node) Promote(_ context.Context, req *networkpluginv1alpha1.PromoteRequest) (*networkpluginv1alpha1.PromoteResponse, error) {
	key, err := subjectKey(req.GetSubject())
	if err != nil {
		return nil, err
	}
	id := req.GetAttachmentId()
	n.mu.Lock()
	err = n.commit(func(st *State, t *subject.Tracker) error {
		mid, iface, epoch := "", "", int64(0)
		if a, ok := st.Attachments[id]; ok {
			mid, iface, epoch = a.MachineID, a.Interface, a.Epoch
		} else if r, ok := st.Released[id]; ok {
			mid, iface, epoch = r.MachineID, r.Interface, r.Epoch
		} else {
			return status.Errorf(codes.NotFound, "attachment %s is unknown", id)
		}
		if mid+"/"+iface != key || epoch != req.GetEpoch() {
			return eristatus.Conflict("attachment %s is held for subject %s/%s at epoch %d", id, mid, iface, epoch)
		}
		if err := t.Promote(key, epoch); err != nil {
			return err
		}
		if a, ok := st.Attachments[id]; ok {
			a.Active = true
			st.Attachments[id] = a
		}
		return nil
	})
	n.mu.Unlock()
	if err != nil {
		return nil, err
	}
	n.notify()
	return &networkpluginv1alpha1.PromoteResponse{}, nil
}

// Detach removes the attachment's tap and DHCP server, and then forgets it: a
// Detach that fails keeps the attachment, and its retry deletes again. Of an id
// node.json does not have it removes the tap the kernel may still have
// (clearUnknown), and tombstones it: an Attach the Detach overtook is refused,
// after a restart too. So OK means that its tap is gone. Like every cleanup verb
// it never fails, but for the kernel refusing or the state not being saved.
//
// Its VNI's devices go with the VNI's last tap, by a sweep, which knows a tap
// that node.json lost too. An error of the sweep is logged only: it may be
// another attachment's device, which must not hold up this one's VM, and Repair
// sweeps again.
func (n *Node) Detach(_ context.Context, req *networkpluginv1alpha1.DetachRequest) (*networkpluginv1alpha1.DetachResponse, error) {
	id := req.GetAttachmentId()
	n.mu.Lock()
	delete(n.waits, id)
	if a, ok := n.state.Attachments[id]; ok {
		if err := n.unplumb(a); err != nil {
			n.mu.Unlock()
			return nil, status.Errorf(codes.Unavailable, "unplumbing attachment %s: %v", id, err)
		}
	} else if err := n.clearUnknown(id); err != nil {
		n.mu.Unlock()
		return nil, status.Errorf(codes.Unavailable, "removing what is left of attachment %s: %v", id, err)
	}
	err := n.commit(func(st *State, t *subject.Tracker) error {
		if a, ok := st.Attachments[id]; ok {
			t.Release(a.MachineID+"/"+a.Interface, id)
			delete(st.Attachments, id)
			st.Released[id] = Released{MachineID: a.MachineID, Interface: a.Interface, Epoch: a.Epoch}
		} else if key, err := subjectKey(req.GetSubject()); err == nil {
			t.Tombstone(key, id)
		}
		return nil
	})
	if err == nil {
		if err := n.sweep(); err != nil {
			n.cfg.Log.Error("removing devices of no attachment after a Detach; it is retried", "attachment", id, "error", err)
		}
	}
	n.mu.Unlock()
	if err != nil {
		return nil, err
	}
	n.notify()
	return &networkpluginv1alpha1.DetachResponse{}, nil
}

// unplumb removes an attachment's DHCP server and tap. Called with mu held.
func (n *Node) unplumb(a Attachment) error {
	if c, ok := n.dhcp[a.Tap]; ok {
		_ = c.Close()
		delete(n.dhcp, a.Tap)
	}
	return n.cfg.Dataplane.DeleteTap(a.Tap)
}

// clearUnknown removes the tap of attachment id, which node.json does not have:
// the file may have been lost while a VM had the tap open, and New left it then.
// It goes even if it is open, as a Detach comes once the VM is gone. A tap that
// node.json has under another id is that attachment's, and stays: the two ids hash
// alike, and id has none. Called with mu held.
func (n *Node) clearUnknown(id string) error {
	tap := TapName(id)
	for other, a := range n.state.Attachments {
		if a.Tap == tap {
			n.cfg.Log.Warn("leaving the tap of another attachment", "tap", tap, "attachment", other, "detached", id)
			return nil
		}
	}
	return n.cfg.Dataplane.DeleteTap(tap)
}
