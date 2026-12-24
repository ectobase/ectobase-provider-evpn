// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"errors"
	"fmt"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netlink/nl"
	"golang.org/x/sys/unix"
)

// checkSources makes the VXLAN device vx, a bridge port, take a frame only
// from where a frame to its source MAC would go: the FDB's entries, which
// the routes call for, are the list of who may send. Two kernel settings:
//
//   - the port is locked (Linux 5.18): the bridge drops a frame whose source
//     MAC has no entry on this port. That is a MAC without a route, and one
//     that lives on a tap here;
//   - the VXLAN device learns: it drops a frame whose source MAC has a
//     static entry at another VTEP than the one that sent it. That is a
//     holder's old copy, once the MAC has its route to the new one.
//
// What the device learns meanwhile admits nothing (the bridge has no entry
// for it, and the port is locked), and takes none of our own frames: the
// bridge sends the port nothing for a MAC without an entry. A static entry
// written later replaces a learned one, which never replaces it.
//
// Both change in place. An older kernel ignores the lock without an error,
// so it is read back.
func checkSources(vx netlink.Link) error {
	if err := setLearning(vx); err != nil {
		return fmt.Errorf("vxlan learning on: %w", err)
	}
	if err := setLocked(vx, true); err != nil {
		return fmt.Errorf("locking the bridge port: %w", err)
	}
	switch on, err := locked(vx); {
	case err != nil:
		return fmt.Errorf("reading the bridge port's lock: %w", err)
	case !on:
		return errors.New("the kernel has no locked bridge ports: Linux 5.18 or later is required")
	}
	return nil
}

// sourcesChecked reports whether checkSources' settings are in force on vx.
func sourcesChecked(vx netlink.Link) (bool, error) {
	if v, ok := vx.(*netlink.Vxlan); !ok || !v.Learning {
		return false, nil
	}
	return locked(vx)
}

// setLearning turns vx's learning on. Only that attribute is sent: LinkModify
// sends them all, and the kernel refuses to change most.
func setLearning(vx netlink.Link) error {
	req := nl.NewNetlinkRequest(unix.RTM_NEWLINK, unix.NLM_F_ACK)
	msg := nl.NewIfInfomsg(unix.AF_UNSPEC)
	msg.Index = int32(vx.Attrs().Index)
	req.AddData(msg)
	info := nl.NewRtAttr(unix.IFLA_LINKINFO, nil)
	info.AddRtAttr(nl.IFLA_INFO_KIND, nl.NonZeroTerminated("vxlan"))
	info.AddRtAttr(nl.IFLA_INFO_DATA, nil).AddRtAttr(nl.IFLA_VXLAN_LEARNING, []byte{1})
	req.AddData(info)
	_, err := req.Execute(unix.NETLINK_ROUTE, 0)
	return err
}

// setLocked sets the bridge port's lock, which the netlink library has no
// call for.
func setLocked(port netlink.Link, on bool) error {
	req := nl.NewNetlinkRequest(unix.RTM_SETLINK, unix.NLM_F_ACK)
	msg := nl.NewIfInfomsg(unix.AF_BRIDGE)
	msg.Index = int32(port.Attrs().Index)
	req.AddData(msg)
	val := []byte{0}
	if on {
		val[0] = 1
	}
	info := nl.NewRtAttr(unix.IFLA_PROTINFO|unix.NLA_F_NESTED, nil)
	info.AddRtAttr(unix.IFLA_BRPORT_LOCKED, val)
	req.AddData(info)
	_, err := req.Execute(unix.NETLINK_ROUTE, 0)
	return err
}

// locked reads the bridge port's lock; false where the kernel has none.
func locked(port netlink.Link) (bool, error) {
	req := nl.NewNetlinkRequest(unix.RTM_GETLINK, unix.NLM_F_REQUEST)
	msg := nl.NewIfInfomsg(unix.AF_UNSPEC)
	msg.Index = int32(port.Attrs().Index)
	req.AddData(msg)
	msgs, err := req.Execute(unix.NETLINK_ROUTE, 0)
	if err != nil {
		return false, err
	}
	for _, m := range msgs {
		if len(m) < unix.SizeofIfInfomsg {
			continue
		}
		// The port's settings are IFLA_LINKINFO's slave data.
		attrs := m[unix.SizeofIfInfomsg:]
		for _, typ := range []uint16{unix.IFLA_LINKINFO, nl.IFLA_INFO_SLAVE_DATA, unix.IFLA_BRPORT_LOCKED} {
			if attrs, err = attribute(attrs, typ); err != nil {
				return false, err
			}
		}
		if len(attrs) > 0 {
			return attrs[0] != 0, nil
		}
	}
	return false, nil
}

// attribute returns the value of the attribute typ in b, nil without one.
func attribute(b []byte, typ uint16) ([]byte, error) {
	attrs, err := nl.ParseRouteAttr(b)
	if err != nil {
		return nil, err
	}
	for _, a := range attrs {
		if a.Attr.Type&^(unix.NLA_F_NESTED|unix.NLA_F_NET_BYTEORDER) == typ {
			return a.Value, nil
		}
	}
	return nil, nil
}
