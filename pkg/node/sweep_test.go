// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vishvananda/netlink"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dhcpd"
)

func hasLink(name string) bool {
	_, err := netlink.LinkByName(name)
	return err == nil
}

// indexes are the links' ifindexes: a link made again has another.
func indexes(t *testing.T, names ...string) []int {
	t.Helper()
	out := make([]int, 0, len(names))
	for _, name := range names {
		l, err := netlink.LinkByName(name)
		must(t, err)
		out = append(out, l.Attrs().Index)
	}
	return out
}

// TestRepairSweepsATapOnceItIsClosed: a tap that a VM still had open when the
// agent started without its node.json goes with the first Repair after it is
// closed. Neither a recorded attachment's devices nor any that are not marked go.
func TestRepairSweepsATapOnceItIsClosed(t *testing.T) {
	userns.Require(t)
	dir, dp := t.TempDir(), dataplane.Netlink{}
	lost, kept := TapName("lost"), TapName("kept")
	foreign := []string{"ectoforeign", "br-10"}
	t.Cleanup(func() {
		_, _ = dp.DeleteTap(lost), dp.DeleteTap(kept)
		_, _ = dp.DeleteVNI(7), dp.DeleteVNI(8)
		for _, name := range foreign {
			if l, err := netlink.LinkByName(name); err == nil {
				_ = netlink.LinkDel(l)
			}
		}
	})
	must(t, netlink.LinkAdd(&netlink.Tuntap{LinkAttrs: netlink.LinkAttrs{Name: foreign[0]}, Mode: netlink.TUNTAP_MODE_TAP, Flags: netlink.TUNTAP_NO_PI}))
	must(t, netlink.LinkAdd(&netlink.Bridge{LinkAttrs: netlink.LinkAttrs{Name: foreign[1]}}))
	n, _ := newNode(t, dir, dp)
	_, err := n.Attach(context.Background(), attachVNI("lost", 7, "m1"))
	must(t, err)
	closeTap := openTap(t, lost)
	n = losesState(t, n, dir, dp)
	_, err = n.Attach(context.Background(), attachVNI("kept", 8, "m2")) // no VM has it open yet
	must(t, err)
	all := []string{lost, dataplane.BridgeName(7), dataplane.VXLANName(7), kept, dataplane.BridgeName(8), dataplane.VXLANName(8), foreign[0], foreign[1]}
	before := indexes(t, all...)
	for range 2 {
		must(t, n.Repair())
		if after := indexes(t, all...); !slices.Equal(after, before) {
			t.Fatalf("with the tap open: %v were %v, now %v", all, before, after)
		}
	}
	closeTap()
	must(t, n.Repair())
	for _, name := range all[:3] {
		if hasLink(name) {
			t.Errorf("%s is left after the tap was closed", name)
		}
	}
	if after := indexes(t, all[3:]...); !slices.Equal(after, before[3:]) {
		t.Errorf("%v were %v, now %v", all[3:], before[3:], after)
	}
}

// TestRepairSweepsABridgeWithoutItsVXLAN: a bridge of the agent whose VXLAN
// device is gone goes too; one with a tap that a VM has open stays, and a
// recorded attachment gets its VXLAN device back.
func TestRepairSweepsABridgeWithoutItsVXLAN(t *testing.T) {
	userns.Require(t)
	dir, dp := t.TempDir(), dataplane.Netlink{}
	busy := TapName("busy")
	t.Cleanup(func() {
		_, _ = dp.DeleteTap(busy), dp.DeleteTap(TapName("kept"))
		_, _, _ = dp.DeleteVNI(7), dp.DeleteVNI(8), dp.DeleteVNI(9)
	})
	n, _ := newNode(t, dir, dp)
	_, err := n.Attach(context.Background(), attachVNI("busy", 8, "m1"))
	must(t, err)
	closeTap := openTap(t, busy)
	n = losesState(t, n, dir, dp)
	_, err = n.Attach(context.Background(), attachVNI("kept", 9, "m2"))
	must(t, err)
	must(t, dp.EnsureVNI(7, "", vtep, 1450))
	for _, vni := range []uint32{7, 8, 9} {
		l, err := netlink.LinkByName(dataplane.VXLANName(vni))
		must(t, err)
		must(t, netlink.LinkDel(l))
	}
	stay := []string{dataplane.BridgeName(8), busy, dataplane.BridgeName(9), TapName("kept")}
	before := indexes(t, stay...)
	must(t, n.Repair())
	if hasLink(dataplane.BridgeName(7)) {
		t.Error("a bridge without its VXLAN device is left")
	}
	if after := indexes(t, stay...); !slices.Equal(after, before) {
		t.Errorf("%v were %v, now %v", stay, before, after)
	}
	if !hasLink(dataplane.VXLANName(9)) {
		t.Error("the recorded attachment's VXLAN device is not back")
	}
	closeTap()
	must(t, n.Repair())
	if hasLink(busy) || hasLink(dataplane.BridgeName(8)) {
		t.Error("the tap or its bridge is left after the tap was closed")
	}
}

// TestTheSweepNeverTouchesAnAttach: Attach, Detach and Repair at the same time,
// on real devices. The tap of an attachment, and its VNI's devices, are the same
// after the Attach and after later sweeps.
func TestTheSweepNeverTouchesAnAttach(t *testing.T) {
	userns.Require(t)
	dir, dp := t.TempDir(), dataplane.Netlink{}
	n, _ := newNode(t, dir, dp)
	var sweeps atomic.Int64
	stop, swept := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(swept)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := n.Repair(); err != nil {
				t.Errorf("Repair: %v", err)
				return
			}
			sweeps.Add(1)
		}
	}()
	round := func(worker, i int) error {
		id, machine, vni := fmt.Sprintf("w%d-%d", worker, i), fmt.Sprintf("m%d", worker), uint32(20+worker)
		if _, err := n.Attach(context.Background(), attachVNI(id, vni, machine)); err != nil {
			return err
		}
		names := []string{TapName(id), dataplane.BridgeName(vni), dataplane.VXLANName(vni)}
		read := func() ([]int, error) {
			var out []int
			for _, name := range names {
				l, err := netlink.LinkByName(name)
				if err != nil {
					return nil, fmt.Errorf("%s: %w", name, err)
				}
				out = append(out, l.Attrs().Index)
			}
			return out, nil
		}
		before, err := read()
		if err != nil {
			return fmt.Errorf("after Attach: %w", err)
		}
		for from, deadline := sweeps.Load(), time.Now().Add(20*time.Second); sweeps.Load() < from+2; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				return errors.New("no sweep ran for 20 s")
			}
		}
		if after, err := read(); err != nil || !slices.Equal(after, before) {
			return fmt.Errorf("after two sweeps %v were %v, now %v (%w)", names, before, after, err)
		}
		if _, err := n.Detach(context.Background(), detachOf(id, machine)); err != nil {
			return err
		}
		if _, err := netlink.LinkByName(names[0]); err == nil {
			return fmt.Errorf("%s is left after its Detach", names[0])
		}
		return nil
	}
	var workers sync.WaitGroup
	for worker := range 4 {
		workers.Go(func() {
			for i := range 8 {
				if err := round(worker, i); err != nil {
					t.Errorf("worker %d, round %d: %v", worker, i, err)
					return
				}
			}
		})
	}
	workers.Wait()
	close(stop)
	<-swept
	expectDevices(t, dp, "at the end", nil)
}

// TestTheSweepSaysOnceWhatItLeaves: a tap in use is logged with the first sweep
// that leaves it, and again only after it was closed or gone in between.
func TestTheSweepSaysOnceWhatItLeaves(t *testing.T) {
	dp := dataplane.NewFake()
	must(t, dp.EnsureVNI(8, "", vtep, 1450))
	tap := dataplane.Tap{Name: "ectobusy00000", VNI: 8, MTU: 1450, Queues: 1, Guard: dataplane.Guard{
		MAC: net.HardwareAddr{2, 0xec, 0, 0, 0, 0x98}, IP: netip.MustParseAddr("10.1.0.98"), ServerMAC: ServerMAC(8), ServerIP: netip.MustParseAddr("10.1.0.1"),
	}}
	must(t, dp.EnsureTap(tap))
	dp.SetInUse(tap.Name, true)
	var logs bytes.Buffer
	n, err := New(Config{VTEP: vtep, StateDir: t.TempDir(), Dataplane: dp, DHCP: (&fakeDHCP{running: map[string]dhcpd.Lease{}}).serve,
		Log: slog.New(slog.NewTextHandler(&logs, nil))})
	must(t, err)
	t.Cleanup(n.Close)
	for range 3 {
		must(t, n.Repair())
	}
	if got := strings.Count(logs.String(), "level=ERROR"); got != 1 {
		t.Fatalf("%d errors logged for one tap in use, want 1:\n%s", got, logs.String())
	}
	expectDevices(t, dp, "in use", []string{tap.Name}, 8)
}

// unreadable is a dataplane that cannot tell whether a tap is in use.
type unreadable struct{ *dataplane.Fake }

func (unreadable) TapInUse(string) (uint32, bool, error) { return 0, false, errors.New("no answer") }

// TestTheSweepKeepsVNIsWhileATapIsUnread: a tap that cannot be read may be open,
// so neither it nor any VNI's devices go.
func TestTheSweepKeepsVNIsWhileATapIsUnread(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	_, err := n.Attach(context.Background(), attachVNI("lost", 7, "m1"))
	must(t, err)
	n = losesState(t, n, dir, unreadable{dp})
	if err := n.Repair(); err == nil {
		t.Fatal("Repair says nothing of a tap it cannot read")
	}
	expectDevices(t, dp, "unread", []string{TapName("lost")}, 7)
}

// TestStartRemovesTemporaryFiles: what an interrupted write of node.json left
// goes at the start, and nothing else does.
func TestStartRemovesTemporaryFiles(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	_, err := n.Attach(context.Background(), attachVNI("a7", 7, "m7"))
	must(t, err)
	n.Close()
	for _, name := range []string{".node.json-123", ".node.json-456", "node.json-old", ".other"} {
		must(t, os.WriteFile(filepath.Join(dir, name), []byte("{"), 0o600))
	}
	must(t, os.Mkdir(filepath.Join(dir, ".node.json-dir"), 0o700))
	n, _ = newNode(t, dir, dp)
	if len(n.Locals()[7]) != 1 {
		t.Fatalf("the attachment is lost: %v", n.Locals())
	}
	entries, err := os.ReadDir(dir)
	must(t, err)
	var left []string
	for _, e := range entries {
		left = append(left, e.Name())
	}
	if want := []string{".node.json-dir", ".other", "node.json", "node.json-old"}; !slices.Equal(left, want) {
		t.Fatalf("files %v, want %v", left, want)
	}
}
