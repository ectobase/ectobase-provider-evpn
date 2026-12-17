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

// exemptChain is its one chain.
const exemptChain = "prerouting"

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
// One transaction replaces the whole table when it is not as it should be
// (exemptionCurrent): it adds the table (so that deleting a missing one is
// no error), deletes it with whatever it holds, a foreign chain or a set
// of another type included, and adds it again with its set, chain and
// rule. It is atomic: no packet sees the table half made. A table as it
// should be is left be, so the repair every 10 s writes only what someone
// changed or deleted (nft flush ruleset). With no bridge of the agent's
// left, the table goes; like the devices, it otherwise outlives the agent,
// which takes it over again when it starts.
func exemptBridges() error {
	bridges, err := agentBridges()
	if err != nil {
		return err
	}
	c, err := nftables.New()
	if err != nil {
		return err
	}
	if exemptionCurrent(c, bridges) {
		return nil
	}
	tbl := &nftables.Table{Family: nftables.TableFamilyBridge, Name: Mark}
	c.AddTable(tbl)
	c.DelTable(tbl)
	if len(bridges) > 0 {
		c.AddTable(tbl)
		set := &nftables.Set{Table: tbl, Name: exemptSet, KeyType: nftables.TypeIFName}
		elems := make([]nftables.SetElement, len(bridges))
		for i, b := range bridges {
			elems[i] = nftables.SetElement{Key: ifname(b)}
		}
		if err := c.AddSet(set, elems); err != nil {
			return err
		}
		ch := c.AddChain(&nftables.Chain{
			Name: exemptChain, Table: tbl, Type: nftables.ChainTypeFilter,
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityRef(exemptPriority),
		})
		c.AddRule(&nftables.Rule{Table: tbl, Chain: ch, Exprs: exemptRule(set)})
	}
	if err := c.Flush(); err != nil {
		return fmt.Errorf("the nftables table %s: %w", Mark, err)
	}
	return nil
}

// exemptRule is the chain's one rule: a frame one of set's bridges
// received is untracked.
func exemptRule(set *nftables.Set) []expr.Any {
	return []expr.Any{
		&expr.Meta{Key: expr.MetaKeyBRIIIFNAME, Register: 1},
		&expr.Lookup{SourceRegister: 1, SetName: set.Name, SetID: set.ID},
		&expr.Notrack{},
	}
}

// exemptionCurrent reports whether the kernel's table is as exemptBridges
// makes it for bridges: none without bridges; else exactly the set of
// them (ifname, no flags), and exactly the one chain (filter, prerouting,
// exemptPriority, policy accept) with exactly its one rule, in a table
// that is not dormant. Whatever it cannot read is not current.
func exemptionCurrent(c *nftables.Conn, bridges []string) bool {
	tbl, err := c.ListTableOfFamily(Mark, nftables.TableFamilyBridge)
	if err != nil || len(bridges) == 0 {
		return len(bridges) == 0 && errors.Is(err, unix.ENOENT)
	}
	if tbl.Flags != 0 {
		return false
	}
	sets, err := c.GetSets(tbl)
	if err != nil || len(sets) != 1 {
		return false
	}
	s := sets[0]
	if s.Name != exemptSet || s.KeyType.Name != nftables.TypeIFName.Name || s.KeyType.Bytes != nftables.TypeIFName.Bytes ||
		s.Anonymous || s.Constant || s.Interval || s.IsMap || s.HasTimeout || s.Dynamic || s.Concatenation {
		return false
	}
	elems, err := c.GetSetElements(s)
	if err != nil || len(elems) != len(bridges) {
		return false
	}
	var names []string
	for _, e := range elems {
		names = append(names, strings.TrimRight(string(e.Key), "\x00"))
	}
	slices.Sort(names)
	if !slices.Equal(names, bridges) {
		return false
	}
	chains, err := c.ListChainsOfTableFamily(nftables.TableFamilyBridge)
	if err != nil {
		return false
	}
	var ours []*nftables.Chain
	for _, ch := range chains {
		if ch.Table != nil && ch.Table.Name == Mark {
			ours = append(ours, ch)
		}
	}
	if len(ours) != 1 {
		return false
	}
	ch := ours[0]
	if ch.Name != exemptChain || ch.Type != nftables.ChainTypeFilter || ch.Hooknum == nil || *ch.Hooknum != *nftables.ChainHookPrerouting ||
		ch.Priority == nil || *ch.Priority != exemptPriority || (ch.Policy != nil && *ch.Policy != nftables.ChainPolicyAccept) {
		return false
	}
	rules, err := c.GetRules(tbl, ch)
	if err != nil || len(rules) != 1 || len(rules[0].Exprs) != 3 {
		return false
	}
	meta, ok1 := rules[0].Exprs[0].(*expr.Meta)
	lookup, ok2 := rules[0].Exprs[1].(*expr.Lookup)
	_, ok3 := rules[0].Exprs[2].(*expr.Notrack)
	return ok1 && ok2 && ok3 && meta.Key == expr.MetaKeyBRIIIFNAME && !meta.SourceRegister && meta.Register == 1 &&
		lookup.SourceRegister == 1 && lookup.SetName == exemptSet && !lookup.Invert && !lookup.IsDestRegSet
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
