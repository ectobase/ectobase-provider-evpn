---
title: "Live migration"
description: "What this provider does when a VM moves while it runs, and what the VM notices"
---

# Live migration

A VM can change its host while it runs, and keeps its address and its connections. This provider needs nothing switched on
for that: the class allows it with `liveMigration: true`, as in [the installation](../install/index.md#class). The hypervisor
and the storage have to allow it too. [Live migration](https://ectobase.dev/operate/live-migration/) in ectobase's guide
says how to turn it on there, where it is an experiment, and how to ask for a move.

## What happens to the network

1. The new host gets an interface with the same address and MAC. The controller announces it as the second choice, so traffic
   still goes to the old host.
2. The guest is sent, and the old host lets go of it.
3. The controller makes the new host the first choice, and withdraws the old one.
4. Each host follows as soon as it has that route. From then on it takes the VM's packets from the new host only.

The MAC of the DHCP server is the same on every host, so the guest notices no other neighbour. It renews its lease where it
is.

## What the VM notices

What the guest sends before the other hosts have the new route is lost. In a test with one reflector on one machine
that took 1 to 10 milliseconds. In the end-to-end test, 148 to 150 of 150 pings were answered during a move.

A host that has lost its reflectors does not learn of the move. Its VMs do not reach the moved one until it
[has a session again](../operate/outages.md#reflectors).

An offline move, and a start after the loss of a host, keep the address too.
