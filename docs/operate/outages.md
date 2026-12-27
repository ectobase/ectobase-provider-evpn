---
title: "Outages"
description: "What goes on and what waits while a reflector, the controller, an agent or an API is down"
---

# Outages

Packets need only the kernels of the hosts. So VMs keep their network through every single failure on this page. What waits is
change: new VMs, moves, and cutting off a lost host.

| Down | The VMs | What waits |
|---|---|---|
| one of two reflectors | nothing changes | nothing |
| all reflectors | keep what they have | new VMs, moves, recoveries |
| the controller, for less than 30 seconds, or with one that takes over | keep what they have | the same |
| the controller, for longer | **lose the other hosts** until it is back | the same |
| an agent | keep what they have | new VMs on this host. It also does not learn of changes elsewhere |
| the API server of the [records](../install/settings.md#records) | keep what they have, as long as the leader's process lives | new VMs, moves, recoveries |
| central's ectobase API | keep what they have | new VMs and networks. The cells go on, and recover |

## Route reflectors { #reflectors }

A host keeps its entries while it has no reflector. It neither learns of new VMs nor of those that left, so it does not reach a VM
that moved, and still hears one that was cut off.

With none connected to the controller, every host says that it is not ready for the provider (`ProviderUnavailable`), and central
places no VM with an interface there. A Fence is recorded at once and waits for its end.

When a reflector starts, it waits for the routes of all controllers, for at most 30 seconds, before it sends anything. That keeps a
host from taking the fabric for empty. **Restart the second one only after that**, and only while a controller runs.

## The controller { #controller }

A restart, or a change to the other one, is not noticed by any VM: the reflectors keep the routes for 30 seconds, and the new leader
announces the same. After that time without a leader the hosts drop their entries.

If it cannot reach the API server of the records, it [freezes](../how-it-works/controller.md#frozen) and the network stays as it
is. Do not restart it then: a new process has nothing to announce until that API server is back.

## An agent { #agent }

It can stop and start at any time. When it starts, it takes over the devices, starts the DHCP servers again, and writes the routes
once it has a session. An interface that it cannot make is tried again every 10 seconds, and holds up no other.

Do not delete `/var/lib/ectobase-evpn/node.json`. If it is lost while VMs run, their taps stay, but the agent does not know them any
more: [A tap of no attachment](troubleshoot.md#on-the-host).

## A host restarts { #reboot }

The VMs, devices and bridges are gone, and so is what the agent had on record: it sees that this is another boot of the host. It
makes an interface again when ectobase asks for one.

## Central is not served { #central }

The controller's `/healthz` and `/readyz` only say that its process runs, as it serves the cells also without central. A mistake
that stays, such as a missing right or a wrong address, therefore looks like an outage. These show it:

```sh
kubectl --context central -n ectobase-system get lease network-plugin.evpn.ectobase.dev -o yaml
kubectl --context central get computecells \
  -o custom-columns='CELL:.metadata.name,SERVED BY:.status.servingProviders[*].name'
kubectl --context central -n ectobase-providers logs -l app.kubernetes.io/component=controller --tail=200
```

- **The Lease.** Its annotation `runtime.ectobase.dev/assessment-sequence` rises about every 10 seconds while central is served. If
  it stands still, look at the log. `renewTime` says less: it goes on if only a right to list is missing.
- **The Machines** say `NetworkReady=False/NoProvider` once `renewTime` is more than 40 seconds old, and not before.
- **The cells.** `evpn.ectobase.dev` is missing where the controller does not reach the cell.
- **The log of the leader** has the cause:

| The log says | What it means |
|---|---|
| `the connection ended; starting it again`, with `connection=central`, every few seconds | central's ectobase API does not answer |
| the same, about every two minutes, and `Failed to watch` | the controller may not list or watch what the line names |
| `the API does not answer; asking again until it does`, with `api=central`, then `the round of host assessments is incomplete` | the API went away while the connection was up |
| `renewing the provider Lease` | it may not write that Lease |
| `the Network controller ended; starting it again` | new networks do not get ready |
