---
title: "Limits"
description: "What this demonstration dataplane does not do, and what can go wrong with it"
---

# Limits

This is a simple demonstration dataplane. It shows how a provider keeps ectobase's rules, and it is small enough to read. This
page says what it leaves out, and the cases in which VMs notice something.

## What it does not have

- no gateway, no routing between networks, no NAT, no way out
- no IPv6, no DNS
- no security groups
- no connection to EVPN switches or routers: only hosts are endpoints
- no other device than a tap, so no vhost-user, VF or vDPA
- no filter on the network between the hosts

## Known gaps { #known-gaps }

**When everything goes down at once**

- **No controller for 30 seconds.** The reflectors drop its routes, and the hosts then drop their entries. VMs on different
  hosts do not reach each other until a controller is back. A second controller prevents that if the first one's process or
  node is gone. It does not while the [records](../install/settings.md#records) cannot be reached, as nobody can lead then.
- **All reflectors restart while no controller is there.** After `deferral-time` (30 seconds) they take the fabric for empty,
  with the same result. If the controller is back sooner, VMs lose the connection for the moment that the routes take. The
  same happens if both reflectors restart in turn meanwhile, so restart the second one only when a controller runs.
- **The records cannot be reached, and more fails.** The leader [freezes](controller.md#frozen) and the hosts keep the
  network. If its process or node goes too, the hosts lose their entries after 30 seconds. If its session with a reflector
  breaks, that reflector drops the routes.

A production dataplane would keep the network in all of these cases, because each host has what it needs.

**When a VM was cut off**

- **A host that does not follow the fabric still hears the old VM.** Its agent is down, or it has no session with a
  reflector. It keeps what it had until it is back. The cut does not wait for it, and names no such host.
- **On the lost host itself nothing is cut off.** If it runs, its own VMs go on reaching the old one over their bridge, until
  the host lets go of it.
- **Its address can have a new owner meanwhile.** If the Machine was deleted and another one got its MAC, the VMs on the old
  host reach the old one, until that host let go. ectobase has a host that comes back do that first.
- **A cut can take 30 to 40 seconds** [after a change of the leader](controller.md#handover), or while a reflector that
  restarted waits.
- **If only the leader is cut off from its records**, and it shares no reflector with the next one, an old route stays at its
  reflector until a connection is back.

**On the hosts**

- **The address of a host in the fabric is fixed** while it has interfaces. [Change it](../operate/index.md#vtep) when the
  host is empty.
- **Two hosts with the same address** look alike to all others. A VM that was cut off on one is heard as long as its MAC is
  routed to the other.
- **What an address says about a host is the host's own word.** See
  [Trust and security](security.md#compromised-host).
- **A small record of each detached interface stays** in `node.json` until the host restarts, some 330 bytes. A host with
  10,000 of them needs about 0.14 seconds for a new interface instead of 0.01.
- **All taps of a host have the same number of queues.**
