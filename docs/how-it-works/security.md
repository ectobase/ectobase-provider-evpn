---
title: "Trust and security"
description: "Who may connect to the reflectors, what a taken-over host can do, and what tenants must not write"
---

# Trust and security

ectobase [trusts its hosts](https://ectobase.dev/how-it-works/security/#what-follows-from-that), and users have no access to
them. This page says how far a host could reach if somebody took it over, and how guests are kept apart.

## Between the parts { #bgp }

- **A reflector takes sessions only** from the networks in `clients` (the hosts) and from the addresses in `originator` (the
  controllers). The [passwords](../install/settings.md#passwords) and GTSM narrow that further.
- **It takes no route from a host.** The agents send none either.
- **A host reads every route of the fabric**: the addresses and MACs of all VMs, and which hosts they are on.
- **The controllers are trusted.** Only the one that leads announces anything.
- **The packets between the hosts are not encrypted**, and nothing on the network between them says who may send VXLAN.

## What a compromised host can and cannot do { #compromised-host }

| It can | It cannot |
|---|---|
| change or drop the traffic of its own VMs, and use their addresses | announce a route, for itself or for another host |
| send into any network, as a VM that runs on it | get the password of the controllers |
| send as any other VM, if it forges the address of that VM's host in the VXLAN packet | move the MAC of another host's VM to itself |
| read every route | keep a VM on the network that was cut off, unless it forges the address of the host that has the VM now |
| claim the address of another host as its own, if its computelet is taken over too. Its VMs' traffic then goes to that host | receive packets for unknown VMs, as nobody floods them |

A controller refuses an interface with another MAC than the leased one, and one on an address that the host does not report.

## Between guests { #guests }

A guest reaches the VMs of its own network, and nobody else. [What a guest may send](host.md#guest) is filtered at its tap,
and the host itself is not in the network. This is **not** covered:

- **Broadcast and multicast.** They reach every VM of the network on every host, at any rate. Only the replies of a DHCP
  server are limited: 10 at once, then 2 each second for a tap.
- **Traffic to VMs of the same network.** There are no security groups.
- **The target in an ARP packet.** Only the sender is checked.
- **A host that was taken over.** The filters run in its own kernel.

There is no rule in the host's own firewall. The filter on each bridge does that work.

## What tenants may do { #tenants }

Let tenants create, read and delete `networks`. You may let them read `networkleases`, which show the addresses of their VMs.
They must not write anything else:

| Resource | What a tenant could do with it |
|---|---|
| `networks/status` | put its VMs into the network of another tenant |
| `networkleases`, `networkaddressclaims` | take or free the address of somebody else |
| `networkvniclaims` | take or free the number of a network |
| `fabricsubjects` | change what is announced and what is cut off |
| `fabricepochs` | change which leader counts |

So give no tenant a role for `evpn.ectobase.dev/*`.

[Objects and rights](../reference/objects.md) lists what the controller itself may do.
