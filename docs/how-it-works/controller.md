---
title: "The controller and its leader"
description: "Why one controller leads, what happens at a change, and what goes on while an API is away"
---

# The controller and its leader

One controller leads, for central and for all cells. It alone announces routes. The others stand by, and do nothing until
they lead. This page explains what that means when a controller restarts, hangs or loses its records.
[Outages](../operate/outages.md) has the short version, by what is down.

## Central and the cells { #cells }

Central assigns a Machine to a cell and lends it the interfaces, for a range of runs. The cell then says by itself where the
VM is, and cuts off a lost run. So the controller has a connection to central and one to
[each cell](https://ectobase.dev/operate/providers/#a-provider-that-serves-cells-directly), and serves the cells also while
central is away. For every call it checks with its record that the cell may make it.

- Which cells there are it reads in central. It keeps that in a ConfigMap, `<release>-known-cells` in `ectobase-providers`,
  so that it can start while central's API is away.
- A cell can only name hosts that are its own, by name and UID, and the address of that very host.
- A cell cannot fill up a record: further runs are refused at 256 KiB, and at 512 KiB the withdrawal of one that never
  began. Cutting off is never refused for that.
- A cell whose API is away holds up no other.
- You cannot run one controller for each cell. All share the leader and the records.

## A new leader { #new-leader }

1. It gets the Lease `ectobase-evpn-controller.evpn.ectobase.dev`, at the earliest 15 seconds after the last leader renewed it.
2. It takes a higher number than every leader before it, from the `FabricEpoch`, and stamps every record with it. From then on
   nothing that an earlier leader writes is accepted.
3. It reads all routes from the records, and only then connects to the reflectors.

The reflectors keep the routes of the old leader meanwhile, for up to 30 seconds. The new one announces the same, so the
hosts notice nothing.

Neither deleting the Lease nor the `FabricEpoch` does harm. The next leader makes a new counter, above every number in the
records.

## Cutting off right after a change { #handover }

While the reflectors still have a route of the old leader, taking back one's own is not enough: the old copy would take its
place. The new leader sees such copies, and does not say that a VM is cut off until they are gone. **So a Fence can take up to
30 seconds after a change of the leader**, or about 40 if the old leader's node died or it had frozen.

It waits only for old routes of that very VM. It also waits while a connected reflector cannot say yet what it has, for
example right after its start. A single controller that restarts on its node waits for nothing, as its new routes replace the
old ones.

It does not wait for a reflector that it has no session with. That one, and the hosts connected to it, can keep the old route
for up to 39 seconds, also a host that has a session with another reflector.

## A leader that cannot reach its records { #frozen }

It stops deciding, and refuses every call. But it keeps its sessions, and so **the hosts keep the network as it is** for as
long as that lasts. The log says `Frozen`. It goes on trying:

- It gets the Lease back: it leads again.
- Another one leads: it lets go of its sessions and ends. The log says `Deposed`. Kubernetes then starts it again, as one that
  stands by. It learns of the other one from the Lease, or from its routes at a reflector if it cannot read the Lease.

## Why there are never two leaders { #two-clocks }

A leader renews its Lease every 2 seconds. Before each call, and every second, it checks that its last renewal began less than
10 seconds ago. It looks at two clocks, one that nobody can set and one that goes on while a machine is suspended. Another one
gets the Lease after 15 seconds at the earliest. So the two do not overlap, and the clocks of the machines need not agree.

One case is left. If a hypervisor pauses the controller's machine so that both clocks stop, it believes for less than 10
seconds after waking that it leads. What it writes is refused by then. But it can announce its old routes once more for up to
a second, and the reflectors then keep them for up to 30 seconds.

## What a controller says about a host { #readiness }

At least every 10 seconds the controller says for each host whether it can take a VM with an interface. It is ready unless

| Reason | Meaning |
|---|---|
| `ProviderUnavailable` | the controller has no session with any reflector. Then no host is ready |
| `NoHostAddress` | the host reports no IPv4 address |

It does not know whether the agent runs or has its sessions. The computelet of the host reports the first, and the agent's log
says the second. If the controller cannot read one of its records, every host says `FenceIntegrityHealthy=False`, because
nobody knows what that record had cut off ([what to do](../operate/troubleshoot.md#records)).
