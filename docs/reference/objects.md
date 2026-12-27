---
title: "Objects and rights"
description: "The kinds of evpn.ectobase.dev, who writes them, and what the provider may do in central"
---

# Objects and rights

The kinds are in the group `evpn.ectobase.dev/v1alpha1`. Users write only `Network`. The rest belongs to the provider, and
[tenants must not write it](../how-it-works/security.md#tenants).

| Kind | Where | What it is |
|---|---|---|
| `Network` | the user's namespace | a private network |
| `NetworkLease` | the same | the address and MAC of one interface: Machine, interface, network, and the grants that use it. Its name is `<UID of the Machine>.<interface>.<network>` |
| `NetworkAddressClaim` | the same | one for each address and MAC in use, named by it |
| `NetworkVNIClaim` | the cluster | one for each VNI in use, named by it |
| `FabricSubject` | `ectobase-evpn-system` | the record of one interface: which run may be announced, and where |
| `FabricEpoch` | the same | the counter of the leaders |

The last two are in the API server that you [chose for the records](../install/settings.md#records).

## Network { #network }

| Field | Rule |
|---|---|
| `metadata.name` | at most 63 characters |
| `spec.cidr` | an IPv4 network address from /16 to /30. It cannot be changed |
| `spec.mtu` | optional, 576 to 9000. It cannot be set, changed or removed later |
| `status.vni` | the number of the network. It is set once |
| `status.mtu` | the MTU that counts: the smaller one of `spec.mtu` and `fabric-mtu` − 50. It is set once |

| Condition | Reason | Meaning |
|---|---|---|
| `Ready=True` | `Allocated` | it has its VNI and MTU. Only then interfaces get an address |
| `Ready=False` | `VNIRangeExhausted` | no VNI is free |
| `Ready=False` | `VNIConflict` | another network has claimed its VNI |
| `MTUCapped=True` | `FabricMTU` | `spec.mtu` was too large. Otherwise the condition is absent |

The finalizer `evpn.ectobase.dev/network` keeps a network until its last lease is gone.

## What the controller may do { #rights }

It runs as the ServiceAccount `<release>-controller` in `ectobase-providers`, and the chart gives it exactly this:

| Where | What |
|---|---|
| the whole cluster | ectobase's ClusterRole `ectobase-network-provider` |
| | read and write `networks` and their status, `networkleases`, `networkaddressclaims`, `networkvniclaims` |
| | get and list `machines`, to see which are gone |
| `ectobase-evpn-system` | `fabricsubjects`, `fabricepochs` and its election Lease. With records elsewhere it has these rights there, and here only reads the `FabricEpoch` |
| `ectobase-system` | the one Lease `network-plugin.evpn.ectobase.dev` |
| `ectobase-providers` | get and update the one ConfigMap `<release>-known-cells` |

The job that registers the provider runs as `<release>-register` in the release's namespace. It may get and update the NetworkPlugin
`evpn.ectobase.dev`, create one, and read the controller's ServiceAccount.

The reflector and the agent have no rights in Kubernetes, and their pods get no token for its API.
