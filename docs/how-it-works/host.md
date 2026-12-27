---
title: "What the agent does on a host"
description: "The devices, who may send into a network, what a guest may send, and the nftables table"
---

# What the agent does on a host

The agent makes a few devices and filters, and looks after them. This page is for whoever wants to see on a host what
belongs to a VM, or why a packet was dropped.

## The devices { #devices }

| Device | One for each | What it is |
|---|---|---|
| `ecto` and 11 hex digits | interface of a VM | the tap that the hypervisor opens |
| `br-<VNI>` | network on this host | the bridge between its VMs |
| `vx-<VNI>` | network on this host | the VXLAN device to the other hosts, on UDP 4789 |

The agent marks each with the alias `ectobase-evpn`, and on a bridge also with the UID of the network. It touches no device
without that mark, whatever its name is.

It writes down the interfaces in `/var/lib/ectobase-evpn/node.json`. **Everything stays when the agent stops**, and VMs go
on. When it starts, it takes over what is there, and removes marked devices that belong to nothing. Every 10 seconds it
compares all of it with what should be there. What somebody changed by hand with `tc`, `nft` or `sysctl` lasts no longer than
that.

## Who may send { #who-may-send }

**A host takes a packet from the fabric only from the host to which its source MAC is routed.** That is how a VM is cut
off: its route goes, and with it the right to send. There is no block that somebody has to lift later.

The kernel does it with two settings on `vx-<VNI>`:

- its bridge port is *locked*: a packet is dropped whose source MAC has no entry there;
- the device *learns*: a packet is dropped whose source MAC has its entry for another host.

To look at it:

```sh
bridge fdb show dev vx-10000        # the entries with "permanent" are the routes
ip -d link show vx-10000            # shows "locked on", and not "nolearning"
```

Entries without `permanent` are senders that were dropped. They have no effect and go after 5 minutes. `learning off` in the
second output is a setting of the bridge port, and right.

## What a guest may send { #guest }

A filter on the tap lets through:

- IPv4 from the guest's own MAC and its leased address,
- ARP with that MAC and address as the sender, or with 0.0.0.0 as a probe.

It drops everything else, such as IPv6, VLAN tags, answers of a DHCP server, and packets with another sender. The guest's
DHCP requests go to the agent, and not into the network.

The MACs of all VMs are fixed entries, here and for the other hosts. So a guest cannot draw the traffic of another one to
itself.

**The host is not part of the network.** The devices have no address, IPv6 is off on them, and a filter on the bridge drops
whatever would go to the host itself. A guest cannot reach its host through them, nor the other way round.

## DHCP { #dhcp }

Each tap has a DHCP server of its own. It offers the leased address for 24 hours, the prefix and the MTU, and calls itself by
the first address of the network. That address has the same MAC on every host, `0a:ec:00` and the VNI. So a guest that moved
renews its lease with the host that it is on. A server that ends is started again within 10 seconds.

## The nftables table { #nftables }

With [`br_netfilter`](../install/requirements.md#firewall) the kernel hands the VMs' packets to the host's firewall. Its
connection tracking would then record them, and its NAT could rewrite their addresses. So the agent has a table of its own,
which exempts its bridges:

```
table bridge ectobase-evpn {
  set bridges { type ifname; elements = { "br-10000", … } }
  chain prerouting {
    type filter hook prerouting priority -300;
    meta ibrname @bridges notrack
  }
}
```

- NAT acts only on tracked packets, so no rule of the host changes those of a VM, whether it is from iptables or nftables.
- Bridges of others, such as Docker's, are not in the set. No sysctl of the host is changed.
- The table comes with the first network on the host and goes with the last. If it is deleted, for example by
  `nft flush ruleset`, it is back within 10 seconds. Connections that begin in between are tracked.
- **Without nftables no interface comes up**, also where `br_netfilter` is not loaded. Docker or Kubernetes could load it at
  any time, and the VMs' addresses would then change without a sign.

It does not filter. [The firewall of the hosts](../install/requirements.md#firewall) says what you have to allow.

## One network for each bridge { #one-network }

The VNI of a deleted network can go to a new one, while a host that was cut off still runs a VM of the old one. On one bridge
the two could reach each other. So a bridge belongs to one network, by its UID. An interface of another network with the same
VNI waits until the last one of the first is gone. That has no time limit, and a restart of the agent does not change it.
[What you see then](../operate/troubleshoot.md#vni-in-use).
