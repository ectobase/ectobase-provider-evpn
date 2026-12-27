---
title: "What the fabric and the hosts need"
description: "Connections, MTU, kernel, firewall and br_netfilter: what to check before the installation"
---

# What the fabric and the hosts need

The *fabric* is the network between the hosts, over which their VMs reach each other. Check this page before you
[install](index.md). Most of it holds on any current distribution. The [firewall of the hosts](#firewall) is what goes
wrong most often.

## Connections { #connections }

| From | To | Port | For |
|---|---|---|---|
| each host | each other host | UDP 4789 | the traffic of the VMs, in VXLAN |
| each host | each route reflector | TCP 179 | the routes |
| the controller | each route reflector | TCP 179 | the routes |
| the controller | the API of central and of each cell | theirs | grants and fences |

- **All of it is IPv4.** The addresses of the hosts, of the reflectors' sessions and of the VMs are IPv4.
- **No NAT in between.** A host is known by its own address, and a reflector takes a session only from the addresses that
  you list.
- **Each part has a fixed address**: the hosts, the reflectors and each controller. With the chart they are the addresses
  of their nodes.

## MTU { #mtu }

VXLAN adds 50 bytes to each packet. So the network between the hosts needs an MTU that is at least 50 above that of the
VMs' networks. With 1500 between the hosts, VMs get 1450.

If yours is larger, set `controller.flags.fabric-mtu` to it. Do that before you make networks: a `Network` keeps the MTU
that it got first.

## Each host { #hosts }

- **Linux 5.18 or later.** An older kernel has no locked bridge ports, which decide
  [who may send](../how-it-works/host.md#who-may-send), and no interface comes up on it.

    Better take 6.9 or later, or 6.1.90, 6.6.30 or 6.8.9 of their series. These drop VXLAN packets with an invalid source
    address. Without that, a host that somebody took over can draw the broadcasts of a network to itself.

- **These kernel modules.** The chart loads those that are missing, and every distribution has them:

    | Module | For |
    |---|---|
    | `vxlan`, `bridge`, `tun` | the devices |
    | `sch_ingress`, `cls_bpf`, `act_gact` | the filters on them |
    | `nf_tables`, `nft_ct`, `nft_meta_bridge` | keeping the VMs' traffic out of the host's connection tracking |

- **The host's address in the fabric among its `storageAddresses`.** That is the list in `cell.hosts` of
  [the cell's values](https://ectobase.dev/operate/cell/#hosts-in-the-values). The address is the node's IP, unless you
  set `node.flags.vtep-address`. If it is not in the list, the controller refuses every interface of the host. If the
  host has one address for the storage and another for the fabric, list both.
- **A DHCP client and a network manager that leave `ecto*`, `br-*` and `vx-*` alone.** For dhcpcd that is
  `denyinterfaces`.

A host that was booted with `ipv6.disable=1` works.

??? note "On NixOS"

    The modules are elsewhere, and link into the Nix store. Set

    ```yaml
    node:
      modulesPath: /run/booted-system/kernel-modules/lib/modules
      mountNixStore: true
    ```

    or load the modules with `boot.kernelModules` and set `node.loadModules: false`.

## The firewall of the hosts { #firewall }

On a Kubernetes node or a Docker host the kernel module `br_netfilter` is mostly loaded, with
`net.bridge.bridge-nf-call-iptables=1`. The host's firewall then sees the packets that pass a bridge, and so those of
the VMs too.

**NAT and connection tracking are taken care of.** The agent keeps the VMs' packets out of both, with
[a small nftables table](../how-it-works/host.md#nftables) of its own.

**Filter rules are not.** A rule that drops forwarded packets drops those of the VMs. Two are common: Docker's policy
`DROP` for `FORWARD`, and a chain that accepts only `ct state established,related`. No rule of the agent can undo a drop,
so accept its ports first:

=== "iptables"

    ```sh
    iptables -I FORWARD -m physdev --physdev-is-bridged --physdev-in ecto+ -j ACCEPT
    iptables -I FORWARD -m physdev --physdev-is-bridged --physdev-in vx-+ -j ACCEPT
    ```

    With Docker, put them into its chain `DOCKER-USER` instead of `FORWARD`.

=== "nftables"

    Name the bridges of the networks, `br-` and the VNI of each. Do not write `br-*`, which would accept Docker's bridges
    too:

    ```sh
    nft insert rule inet filter forward iifname { "br-10000", "br-10001" } oifname { "br-10000", "br-10001" } accept
    ```

Or turn those calls off, if nothing else on the host needs them.

!!! warning "No conntrack zones on these bridges"

    A rule that sets a conntrack zone (`ct zone set`, `CT --zone`) on the VMs' packets makes the kernel track them again,
    and the host's NAT then changes their addresses.

The packets between the hosts, UDP 4789, are the host's own traffic. Let them through, and let no NAT rule touch them.
