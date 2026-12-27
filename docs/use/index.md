---
title: "Use"
description: "Make a Network, give a VM an interface in it, and what the VM gets"
---

# Use

This page makes a private network and puts VMs into it. The operator has made the class `evpn`
([Install](../install/index.md#class)). All objects are in your own namespace.

## Make a network { #network }

```yaml
apiVersion: evpn.ectobase.dev/v1alpha1
kind: Network
metadata:
  name: blue
  namespace: default
spec:
  cidr: 10.10.0.0/24
```

```sh
kubectl wait networks.evpn.ectobase.dev/blue --for=condition=Ready --timeout=1m
kubectl get networks.evpn.ectobase.dev
```

- **`cidr`** is an IPv4 network from /16 to /30. The first address is taken. It may be that of another network too: networks
  are separate.
- **`mtu`** can be set beside it, from 576 to 9000. Without it you get the largest that fits, mostly 1450.
- **Neither can be changed later.** Make a new network for that.
- The name has at most 63 characters.

## Give a VM an interface in it { #machine }

```yaml
apiVersion: compute.ectobase.dev/v1alpha1
kind: Machine
metadata:
  name: web
  namespace: default
spec:
  power: "On"
  machineClassRef: {name: small}
  interfaces:
    - name: net0
      attachment:
        className: evpn
        ref: {apiGroup: evpn.ectobase.dev, kind: Network, name: blue}
  volumes:
    - name: root
      volumeRef: {name: web-root}
```

The class `small` and the volume are those of [The first Machine](https://ectobase.dev/operate/first-machine/#create-the-vm).
For a VM in two networks, give it a second interface.

The guest needs no settings but DHCP. This shows the address it gets, if you may read the leases:

```sh
kubectl get networkleases.evpn.ectobase.dev \
  -o custom-columns=MACHINE:.spec.machine,INTERFACE:.spec.interface,NETWORK:.spec.network,IP:.spec.ip,MAC:.spec.mac
```

Make a second VM in the network, and the two reach each other, wherever they run.

## What a VM gets { #guest }

- **An address by DHCP**, for 24 hours, with the MTU. It gets no router and no DNS server, as the network has neither.
- **The same address for its whole life.** The address and the MAC stay through a stop, a move and a loss of the host. They are
  free once the Machine is deleted, or no longer has the interface in this network. That can take a minute.
- **IPv4 only, and only from that address.** Everything else that the guest sends is dropped: another address that you set by
  hand, IPv6, and packets with a VLAN tag. The guest cannot run a DHCP server for others.
- **No way out.** The network has no gateway. The guest does not reach its own host, and not the Services of a Kubernetes.

Broadcasts go to every VM of the network on every host, and nothing limits how many there are.

## Delete a network { #delete }

```sh
kubectl delete networks.evpn.ectobase.dev/blue
```

While a Machine still has an interface in it, the network stays `Terminating`. Those Machines run on, and can still move
and be recovered. No other gets an interface there. The network goes with the last of them.

If something waits, see [When something is wrong](../operate/troubleshoot.md).
