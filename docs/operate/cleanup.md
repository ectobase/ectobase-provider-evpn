---
title: "What stays, and who removes it"
description: "What the provider leaves in central and on the hosts, when it goes, and what you must not delete"
---

# What stays, and who removes it

Nearly everything goes by itself. This page is for whoever finds something of the provider and wants to know whether it may go.
[Who cleans up what](https://ectobase.dev/operate/cleanup/) is the same for ectobase.

## In central { #central }

| What | It goes | If it stays |
|---|---|---|
| address and MAC (`NetworkLease`, `NetworkAddressClaim`) | about a minute after the Machine is gone or has given up the interface | see [How long it stays](../how-it-works/addresses.md#lifetime) |
| route of a VM | when ectobase withdraws it or cuts it off | **a Machine that ectobase forgot stays announced**, for example after [central's database was restored](https://ectobase.dev/operate/restore/#restoring-centrals-database). Somebody has to remove it |
| record of an interface (`FabricSubject`) | about a minute after the Machine is gone, all is withdrawn, and no cell has the interface | it stays small, whatever the VM goes through. **Do not delete it** while its Machine exists |
| number of a network (`NetworkVNIClaim`) | with the network | if somebody removed the finalizer of the network by hand, it stays until the range is full. You may delete it then |
| counter of the leaders (`FabricEpoch`) | never, there is one | leave it |
| NetworkPlugin `evpn.ectobase.dev` | never by itself | delete it [with the provider](index.md#remove), last |

A record stays while a cell has the interface, whatever became of the Machine. It ends with that cell's part.

## On a host { #host }

| What | It goes | If it stays |
|---|---|---|
| tap and DHCP server | when ectobase lets go of the interface, or with a restart of the host | a tap that no record names is removed within 10 seconds, unless a VM has it open: [A tap of no attachment](troubleshoot.md#on-the-host) |
| bridge, VXLAN device and nftables table | with the last tap of the network, and the table with the last network | the same |
| entries of ended interfaces in `node.json` | with the next restart of the host | they do no harm |
| files `.node.json-*` | when the agent starts | – |
