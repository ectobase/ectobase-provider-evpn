---
title: "Addresses"
description: "Which address and MAC an interface gets, how long it keeps them, and who frees them"
---

# Addresses

An interface keeps its address and its MAC for as long as its Machine has it. The controller picks both, and writes them into
a `NetworkLease`, one for each interface in each network. A Machine cannot ask for a certain MAC or address.

## No address twice { #claims }

For each address and MAC in use there is a `NetworkAddressClaim` whose name is the address. Kubernetes admits one object of a
name, so no two interfaces get the same, however many controllers run. A `NetworkVNIClaim` does the same for the VNI.

If somebody deletes a lease by hand, its address can go to another interface while the first VM still runs. The controller
then refuses to announce the MAC a second time, with a message that begins with
[`MACInUse:`](../operate/troubleshoot.md#interface).

## How long it stays { #lifetime }

A live or offline move and a recovery begin a new run of the VM, with a new grant. The new grant joins the same lease, so the
guest keeps its address. **The lease stays also when there is no grant for a moment**, as long as the Machine exists and has
the interface in this network.

It goes when the last grant is released and

- the Machine is gone or is being deleted, or
- it no longer has the interface in this network.

The controller looks for such leases every minute (`collect-interval`), and whenever the network changes.

If a Machine's interface moves to another network, it gets a lease there at once. The old one goes with the last grant that
uses it.

## The records of the controller { #subjects }

The `FabricSubject` is something else: it says which run of a VM may be on the network. There is one for each interface. The
controller deletes it when the Machine is gone, all its attachments are withdrawn, and no cell has the interface any more. A
late call for such a Machine is refused also after that, because the controller first asks central whether the Machine
exists.
