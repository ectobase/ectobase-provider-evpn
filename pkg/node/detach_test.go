// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
)

func detachOf(id, machine string) *networkpluginv1alpha1.DetachRequest {
	return &networkpluginv1alpha1.DetachRequest{AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: machine, Interface: "eth0"}, Epoch: 1}
}

// losesState is n's agent started again without its node.json.
func losesState(t *testing.T, n *Node, dir string, dp dataplane.Dataplane) *Node {
	t.Helper()
	n.Close()
	must(t, os.Remove(filepath.Join(dir, "node.json")))
	n, _ = newNode(t, dir, dp)
	return n
}

// expectDevices checks the agent's taps and VNIs.
func expectDevices(t *testing.T, dp dataplane.Dataplane, when string, taps []string, vnis ...uint32) {
	t.Helper()
	gotTaps, err := dp.Taps()
	must(t, err)
	gotVNIs, err := dp.VNIs()
	must(t, err)
	slices.Sort(taps)
	slices.Sort(gotTaps)
	if !slices.Equal(gotTaps, taps) || !slices.Equal(gotVNIs, vnis) {
		t.Fatalf("%s: taps %v, VNIs %v; want %v, %v", when, gotTaps, gotVNIs, taps, vnis)
	}
}

// openTap opens a queue of the tap, as a VM does, until the returned function is
// called or the test ends.
func openTap(t *testing.T, name string) (closeTap func()) {
	t.Helper()
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
	must(t, err)
	closeTap = sync.OnceFunc(func() { _ = unix.Close(fd) })
	t.Cleanup(closeTap)
	ifr, err := unix.NewIfreq(name)
	must(t, err)
	ifr.SetUint16(unix.IFF_TAP | unix.IFF_NO_PI | unix.IFF_VNET_HDR | unix.IFF_MULTI_QUEUE)
	must(t, unix.IoctlIfreq(fd, unix.TUNSETIFF, ifr))
	return closeTap
}

// TestDetachRemovesATapThatNodeJSONLost: the agent lost node.json while a VM
// had the taps open, so it left them at its start. A Detach is OK only once the
// attachment's tap is gone, and the VNI's devices with the last tap of the VNI.
func TestDetachRemovesATapThatNodeJSONLost(t *testing.T) {
	userns.Require(t)
	dir, dp := t.TempDir(), dataplane.Netlink{}
	lost, lost2, known, other := TapName("lost"), TapName("lost2"), TapName("known"), TapName("other")
	t.Cleanup(func() {
		for _, tap := range []string{lost, lost2, known, other} {
			_ = dp.DeleteTap(tap)
		}
		_ = dp.DeleteVNI(7)
		_ = dp.DeleteVNI(8)
	})
	n, _ := newNode(t, dir, dp)
	attach := func(id string, vni uint32, machine, mac string) {
		t.Helper()
		req := attachVNI(id, vni, machine)
		withMAC(req, mac)
		_, err := n.Attach(context.Background(), req)
		must(t, err)
	}
	detach := func(id, machine string) {
		t.Helper()
		for range 2 { // a repeated one is OK too, and changes nothing
			_, err := n.Detach(context.Background(), detachOf(id, machine))
			must(t, err)
		}
	}
	attach("lost", 7, "m1", "02:ec:00:00:07:01")
	attach("lost2", 7, "m2", "02:ec:00:00:07:02")
	attach("other", 8, "m3", "02:ec:00:00:08:01")
	for _, tap := range []string{lost, lost2, other} {
		openTap(t, tap)
	}
	n = losesState(t, n, dir, dp)
	expectDevices(t, dp, "after node.json was lost", []string{lost, lost2, other}, 7, 8)
	attach("known", 7, "m4", "02:ec:00:00:07:04")
	index := func(name string) int {
		t.Helper()
		l, err := netlink.LinkByName(name)
		must(t, err)
		return l.Attrs().Index
	}
	bridge, vxlan := index(dataplane.BridgeName(7)), index(dataplane.VXLANName(7))
	kept := func(when string, taps ...string) {
		t.Helper()
		if index(dataplane.BridgeName(7)) != bridge || index(dataplane.VXLANName(7)) != vxlan {
			t.Fatalf("%s: the devices of VNI 7 were made again", when)
		}
		for _, tap := range taps {
			l, err := netlink.LinkByName(tap)
			must(t, err)
			if l.Attrs().MasterIndex != bridge {
				t.Fatalf("%s: %s is no port of the bridge any more", when, tap)
			}
		}
	}

	detach("lost", "m1")
	expectDevices(t, dp, "after the Detach", []string{lost2, known, other}, 7, 8)
	kept("after the Detach", known, lost2)

	// The last attachment of the VNI that node.json has: its devices stay under
	// the other lost tap, which a VM still has open.
	detach("known", "m4")
	expectDevices(t, dp, "after the Detach of the known one", []string{lost2, other}, 7, 8)
	kept("after the Detach of the known one", lost2)

	// A lost tap alone in its VNI goes with the VNI's devices.
	detach("other", "m3")
	expectDevices(t, dp, "after the Detach of the last of VNI 8", []string{lost2}, 7)
	kept("after the Detach of the last of VNI 8", lost2)
	detach("lost2", "m2")
	expectDevices(t, dp, "at the end", nil)
	if _, err := n.Attach(context.Background(), attachVNI("lost", 7, "m1")); err == nil {
		t.Fatal("an attachment that was detached was attached again")
	}
}

// TestDetachOfAnUnknownAttachmentNeedsItsOwnTapGone: while the kernel refuses to
// delete the attachment's tap, its Detach is not OK. What else the sweep cannot
// delete, the VNI's devices or a tap of another lost attachment, does not fail
// it: that is logged, and goes with a later repair.
func TestDetachOfAnUnknownAttachmentNeedsItsOwnTapGone(t *testing.T) {
	ctx, dir, dp := context.Background(), t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	lost, foreign := TapName("lost"), TapName("foreign")
	for _, req := range []*networkpluginv1alpha1.AttachRequest{attachVNI("lost", 7, "m1"), attachVNI("foreign", 8, "m2")} {
		_, err := n.Attach(ctx, req)
		must(t, err)
	}
	dp.SetInUse(lost, true)
	dp.SetInUse(foreign, true)
	n = losesState(t, n, dir, dp)
	dp.SetInUse(foreign, false)
	var log bytes.Buffer
	n.cfg.Log = slog.New(slog.NewTextHandler(&log, nil))
	refuse := func(calls ...string) {
		dp.Fail = func(call string) error {
			if slices.Contains(calls, call) {
				return errors.New("the kernel refuses " + call)
			}
			return nil
		}
	}

	refuse("DeleteTap "+lost, "DeleteTap "+foreign)
	for range 2 {
		if _, err := n.Detach(ctx, detachOf("lost", "m1")); status.Code(err) != codes.Unavailable {
			t.Fatalf("Detach while its own tap stays: %v, want Unavailable", err)
		}
		expectDevices(t, dp, "while its own tap stays", []string{lost, foreign}, 7, 8)
	}

	rest := []string{"DeleteVNI 7", "DeleteTap " + foreign, "DeleteVNI 8"}
	refuse(rest...)
	_, err := n.Detach(ctx, detachOf("lost", "m1"))
	must(t, err)
	expectDevices(t, dp, "after the Detach", []string{foreign}, 7, 8)
	for _, call := range rest {
		if !strings.Contains(log.String(), "the kernel refuses "+call) {
			t.Errorf("the log does not say that %s failed:\n%s", call, log.String())
		}
	}
	if _, err := n.Attach(ctx, attachVNI("lost", 7, "m1")); err == nil {
		t.Fatal("an attachment that was detached was attached again")
	}

	dp.Fail = nil
	must(t, n.Repair())
	expectDevices(t, dp, "after a repair", nil)
}

// TestDetachIsNotHeldUpByItsVNI: a VNI's devices that the kernel does not let go do
// not fail the Detach of the VNI's last attachment; a later repair removes them.
func TestDetachIsNotHeldUpByItsVNI(t *testing.T) {
	ctx, dp := context.Background(), dataplane.NewFake()
	n, _ := newNode(t, t.TempDir(), dp)
	_, err := n.Attach(ctx, attachVNI("last", 7, "m1"))
	must(t, err)
	dp.Fail = func(call string) error {
		if call == "DeleteVNI 7" {
			return errors.New("the kernel refuses")
		}
		return nil
	}
	_, err = n.Detach(ctx, detachOf("last", "m1"))
	must(t, err)
	expectDevices(t, dp, "after the Detach", nil, 7)
	dp.Fail = nil
	must(t, n.Repair())
	expectDevices(t, dp, "after a repair", nil)
}

// TestDetachLeavesTheTapOfAnIDThatHashesAlike: a tap that node.json has under
// another id is not the detached one's, whose own Attach was refused for it. The
// Detach is OK, as the detached id has nothing, and leaves the tap.
func TestDetachLeavesTheTapOfAnIDThatHashesAlike(t *testing.T) {
	dir, dp := t.TempDir(), dataplane.NewFake()
	n, _ := newNode(t, dir, dp)
	_, err := n.Attach(context.Background(), attachVNI("holder", 7, "m1"))
	must(t, err)
	n.Close()
	// No two ids that hash alike are known: node.json says that holder's tap
	// is the one of "alike".
	st, err := loadState(dir)
	must(t, err)
	a := st.Attachments["holder"]
	a.Tap = TapName("alike")
	st.Attachments["holder"] = a
	must(t, st.save(dir))
	n, d := newNode(t, dir, dp)
	expectDevices(t, dp, "before", []string{TapName("alike")}, 7)
	for range 2 {
		_, err = n.Detach(context.Background(), detachOf("alike", "m2"))
		must(t, err)
		expectDevices(t, dp, "after the Detach of alike", []string{TapName("alike")}, 7)
	}
	if !slices.Equal(d.taps(), []string{TapName("alike")}) {
		t.Fatalf("DHCP on %v, want it on holder's tap", d.taps())
	}
	_, err = n.Detach(context.Background(), detachOf("holder", "m1"))
	must(t, err)
	expectDevices(t, dp, "after the Detach of holder", nil)
}
