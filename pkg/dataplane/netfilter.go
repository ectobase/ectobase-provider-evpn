// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

// exemptSet is the set of the agent's nftables table (bridge family,
// named Mark) that holds its bridges' names.
const exemptSet = "bridges"

// exemptPriority is the agent's chain's priority on the bridge's
// prerouting hook: before the bridge's conntrack (-200,
// nf_conntrack_bridge) and br_netfilter (0), which hands bridged IPv4 and
// IPv6 to the host's iptables and nftables.
const exemptPriority = -300

// exemptBridges makes the agent's nftables table hold exactly the
// agent's bridges (marked br-<vni>): its one rule marks every frame that
// one of them receives, on any port, untracked (notrack) before any
// conntrack sees it. br_netfilter, which a Kubernetes node or a Docker
// host loads with bridge-nf-call-iptables 1 for every bridge (the
// bridge's own nf_call_iptables 0 does not override it), then still hands
// the tenant's frames to the host's IPv4 and IPv6 hooks, but untracked:
// conntrack keeps no entry of them, and no NAT rule (iptables-nft, -legacy
// or nftables: all NAT runs on conntrack) touches them. Other bridges
// (Docker's, a CNI's) are left alone, and no global sysctl is changed.
//
// One atomic transaction makes the table, chain and set as they should be
// (the set and chain are flushed and refilled), so it also repairs a
// table someone changed or deleted (nft flush ruleset). With no bridge of
// the agent's left, the table goes; like the devices, it otherwise
// outlives the agent, which takes it over again when it starts.
func exemptBridges() error {
	bridges, err := agentBridges()
	if err != nil {
		return err
	}
	c, err := nftables.New()
	if err != nil {
		return err
	}
	tbl := c.AddTable(&nftables.Table{Family: nftables.TableFamilyBridge, Name: Mark})
	if len(bridges) == 0 {
		// Added first, so deleting a missing table is no error.
		c.DelTable(tbl)
		if err := c.Flush(); err != nil {
			return fmt.Errorf("deleting the nftables table %s: %w", Mark, err)
		}
		return nil
	}
	set := &nftables.Set{Table: tbl, Name: exemptSet, KeyType: nftables.TypeIFName}
	elems := make([]nftables.SetElement, len(bridges))
	for i, b := range bridges {
		elems[i] = nftables.SetElement{Key: ifname(b)}
	}
	if err := c.AddSet(set, nil); err != nil {
		return err
	}
	c.FlushSet(set)
	if err := c.SetAddElements(set, elems); err != nil {
		return err
	}
	ch := c.AddChain(&nftables.Chain{
		Name: "prerouting", Table: tbl, Type: nftables.ChainTypeFilter,
		Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityRef(exemptPriority),
	})
	c.FlushChain(ch)
	c.AddRule(&nftables.Rule{Table: tbl, Chain: ch, Exprs: []expr.Any{
		&expr.Meta{Key: expr.MetaKeyBRIIIFNAME, Register: 1},
		&expr.Lookup{SourceRegister: 1, SetName: set.Name, SetID: set.ID},
		&expr.Notrack{},
	}})
	if err := c.Flush(); err != nil {
		return fmt.Errorf("the nftables table %s: %w", Mark, err)
	}
	return nil
}

// agentBridges lists the agent's bridges: marked, named br-<vni>.
func agentBridges() ([]string, error) {
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}
	var out []string
	for _, l := range links {
		s, ok := strings.CutPrefix(l.Attrs().Name, "br-")
		if _, isBridge := l.(*netlink.Bridge); !ok || !isBridge || !marked(l) {
			continue
		}
		if _, ok := vniOf("vx-" + s); ok {
			out = append(out, l.Attrs().Name)
		}
	}
	slices.Sort(out)
	return out, nil
}

// ifname is name as nftables' ifname type holds it: NUL-padded to
// IFNAMSIZ.
func ifname(name string) []byte {
	b := make([]byte, unix.IFNAMSIZ)
	copy(b, name)
	return b
}

// Exempted returns the bridges the agent's nftables table holds, sorted;
// nil when there is no table.
func Exempted() ([]string, error) {
	c, err := nftables.New()
	if err != nil {
		return nil, err
	}
	tbl, err := c.ListTableOfFamily(Mark, nftables.TableFamilyBridge)
	if errors.Is(err, unix.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	set, err := c.GetSetByName(tbl, exemptSet)
	if err != nil {
		return nil, err
	}
	elems, err := c.GetSetElements(set)
	if err != nil {
		return nil, err
	}
	out := []string{}
	for _, e := range elems {
		out = append(out, strings.TrimRight(string(e.Key), "\x00"))
	}
	slices.Sort(out)
	return out, nil
}
