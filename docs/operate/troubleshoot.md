---
title: "When something is wrong"
description: "What you see, what it means, and what to do"
---

# When something is wrong

Look at the Network and the Machine first. Then look at the controller in central and at the agent on the host:

```sh
kubectl --context central get networks.evpn.ectobase.dev -A
kubectl --context central -n <namespace> get machine <machine> -o yaml
kubectl --context central -n ectobase-providers logs -l app.kubernetes.io/component=controller --tail=200
kubectl --context cell-a -n ectobase-evpn-system logs -l app.kubernetes.io/component=node -c node --prefix
```

Of the controllers only one leads, and the other's log is quiet. For what has nothing to do with this provider, see
[Machines that wait](https://ectobase.dev/operate/machines/).

## The Network is not ready { #network }

| Condition | What it means | What to do |
|---|---|---|
| `Ready=False/VNIRangeExhausted` | no number is free | widen [the range](index.md#vni-range), or delete networks. It is tried again every 30 seconds |
| `Ready=False/VNIConflict` | another network has the number of this one. Somebody deleted a `NetworkVNIClaim` | delete one of the two networks and make it again |
| `MTUCapped=True` | `spec.mtu` is more than the fabric takes, so the VMs get less | nothing, or [change the MTU](index.md#mtu) and make the network again |
| no condition at all | no controller serves central | [Central is not served](outages.md#central) |
| it stays `Terminating` | a Machine still has an interface in it | delete the Machine, or take the interface out |

## The VM waits for its interface { #interface }

| What you see | What it means | What to do |
|---|---|---|
| `NetworkReady=False/NoProvider` on the Machine | no controller serves central | [Central is not served](outages.md#central) |
| no host is ready, `ProviderUnavailable`, "no route reflector is connected" | the controller has no session with a reflector | [No session with a reflector](#session) |
| `NoHostAddress` for a host | it reports no IPv4 address | correct its [`storageAddresses`](../install/requirements.md#hosts) |
| "the binding's VTEP … is none of the addresses of host …" | the agent uses an address that the host does not report | the same |
| "network … is not ready" | see above | – |
| "… has no free address" | the network is full | delete Machines, or make a larger network |
| "network … is being deleted" | it takes no new interface | make another network |
| `BindingConflict`, and the message begins with `MACInUse:` | a VM that runs has the MAC already. Somebody deleted a lease by hand. The controller's log names both | delete one of the two Machines |
| "the kernel has no locked bridge ports" | the host's Linux is older than 5.18 | [a newer kernel](../install/requirements.md#hosts) |
| "plumbing attachment …" | the kernel refused a device, a filter or the nftables table | read the rest of the message. Mostly a [kernel module](../install/requirements.md#hosts) is missing |

### Another network still uses the VNI { #vni-in-use }

**You see** that the instance of the Machine is `Ready=False/Conflict`, with "another network still uses VNI … on this host".

**It means** that the number of a deleted network was given to yours, and that the host still runs a VM of the old one. The two must
not share a bridge. Other hosts are not affected, and it is tried again every 10 seconds.

**Usually there is nothing to do**: the host lets go of the old VM once its cell tells it to. If it does not, the agent's log says
whom it waits for (`an interface waits`). Stop that VM.

## No session with a reflector { #session }

The agent and the controller log `Peer Up` for each reflector. If that line is missing:

1. Does the reflector run, and does the host reach its port 179?
2. Is the address of the host in one of the networks of `rr.flags.clients`? For the controller: is that of its node in
   `rr.flags.originator`? The reflector answers nobody else.
3. Do both sides have the same password? The kernel drops packets with a wrong one, so it looks like a dead peer. Passwords that the
   chart generated differ [from one installation to the next](../install/settings.md#passwords).
4. Do `asn` and `ttl-security-hops` have the same value on both sides?

## Two VMs do not reach each other { #no-traffic }

1. **Are both in the same network**, and did each get its address by DHCP? Another address, IPv6 and VLAN tags are
   [dropped](../how-it-works/host.md#guest).
2. **If they are on one host**, a filter rule of the host mostly drops forwarded packets:
   [The firewall of the hosts](../install/requirements.md#firewall).
3. **If only different hosts fail**, look whether one host has the other's VM:

    ```sh
    bridge fdb show dev vx-<VNI> | grep permanent
    ```

    - The MAC is missing: the agent has [no session](#session), or no controller announces it.
    - It is there: UDP 4789 does not get through between the hosts, or NAT changes it. Look with `tcpdump -ni any udp port 4789`.

4. **If small packets pass and large ones do not**, the MTU between the hosts is [too small](../install/requirements.md#mtu).
5. **If the address of a VM arrives changed**, a rule sets a [conntrack zone](../install/requirements.md#firewall), or somebody deleted the
   agent's nftables table a moment ago.

A guest without an address on the right network: look whether its DHCP client runs, and in the agent's log for the tap.

## On the host { #on-the-host }

| The agent's log says | What it means | What to do |
|---|---|---|
| "a tap of no attachment is in use by a VM" | the host has lost its record of a VM that runs (`node.json`) | stop that VM. The tap then goes by itself |
| `reconciling the FDB`, with "its senders stay unchecked" | an entry of the kernel could not be written. Until it is, any host may send into this network | the message names the entry. It is tried again every 10 seconds |
| "node.json is of another boot of the host, but …" | the boot ID changed, and devices of before are still there | find out why the ID changed. The agent keeps its record until then |
| "node.json holds … attachments plumbed with VTEP …" | the agent was given another address while the host has interfaces | give it the old one, or [change it in order](index.md#vtep) |
| "node.json: version … is newer than …" | an older agent was installed over a newer one | install the newer one again |

## The controller does not run { #controller }

| What you see | What it means | What to do |
|---|---|---|
| `helm` fails and names the Issuer or the Secret with the certificate | the controller could not reach the cells | [install central](https://ectobase.dev/operate/central/#install-it) with `certManager.enabled`, or fill the Secret |
| `helm` fails and says that a value is required | `controller.flags.rr`, `node.flags.rr`, `rr.flags.clients` and `rr.flags.originator` have no default | set it |
| `helm` ends with `forbidden` | you may not read what the chart looks up | [Who installs](../install/settings.md#who-installs) |
| a new pod stays `Pending` during an update, "didn't have free ports" | the old one has the port of the node | step 4 of [the installation](../install/index.md#controller) |
| "the certificate with which the controller reaches the cells" | it is not issued yet, or missing | look at the Certificate `<release>-controller-cells` in `ectobase-providers` |
| `not serving yet` | with [records elsewhere](../install/settings.md#own-state): their API server has none, and the Kubernetes under central does not say whether it has | bring that back, or give the controller the right to read there |
| "the state API is empty, and the Kubernetes cluster under central holds this fabric's state" | the place of the records was changed | set the old one again. They cannot be moved |
| `Frozen` | it cannot reach its records | bring their API server back. [Do not restart it](outages.md#controller) |
| `Deposed`, and it restarts | another controller leads | nothing |

### A record cannot be read { #records }

**You see** `FenceIntegrityHealthy=False` for the provider on every host, an incident `undecodable-<name>` (in a cell `undecodable-subject`), and in the log
`skipping a subject that cannot be decoded`.

**It means** that nobody knows what this one record had cut off. Its VM keeps what it had, and every call for it waits. All others are
served, but central places no new VM with an interface.

Look at the `FabricSubject` of that name in `ectobase-evpn-system`. Mostly somebody edited it, or its CRD is of
[another version](index.md#update). Correct that. Do not delete it.
