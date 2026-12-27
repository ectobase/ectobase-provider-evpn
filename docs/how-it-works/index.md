---
title: "How it works"
description: "Who announces where a VM is, how a packet gets there, and where its address comes from"
---

# How it works

One rule explains most of it: **only central says where a VM is.** The controller announces each VM, the route reflectors
pass that on, and the hosts listen. A host never announces anything. So a host that is lost, or that somebody took over,
cannot bring a VM back into the network, and central can take one out without asking the host.

```mermaid
flowchart TB
  subgraph central
    c["controller<br/>(the leader)"]:::central
    s[("records")]:::central
    r["route reflectors"]:::central
  end
  subgraph host
    a["agent"]:::cell
    p["computelet"]:::cell
    d["tap, bridge,<br/>VXLAN device"]:::cell
    v["VM"]:::host
  end
  c --- s
  c -- "routes" --> r
  r -- "routes" --> a
  p -- "attach, detach" --> a
  a --> d
  d --- v
  classDef central fill:#FFE4D0,stroke:#D95F0E,color:#042D31
  classDef cell fill:#CFF1EC,stroke:#0D8A88,color:#042D31
  classDef host fill:#DCE9F5,stroke:#3F6E9A,color:#042D31
```

| Part | It does | It does not |
|---|---|---|
| controller | gives each `Network` its number (VNI), each interface its address, and announces the routes | see a packet of a VM |
| route reflector | passes the controller's routes on to every host | take a route from a host |
| agent | makes the devices, answers DHCP, writes the routes into the kernel | announce anything |

The controller is built on [GoBGP](https://github.com/osrg/gobgp), and so are the reflector and the session of the agent. The
packets go through the kernel alone: a Linux bridge and a VXLAN device for each network on a host.

## From the Machine to the first packet { #start }

1. **You make a Network.** The controller claims a VNI for it, which no other network has.
2. **A Machine gets an interface in it.** The controller picks an address and a MAC, and writes them into the grant of
   the interface.
3. **The host's computelet asks the agent for the interface.** The agent makes a tap for the VM, on the bridge of the
   network, and starts a DHCP server for this one tap. It answers with the address of the host in the fabric, its *VTEP*.
4. **The cell tells the controller where the VM is.** The controller checks that the host has that address, writes a record,
   and announces the MAC and the address with this host.
5. **Every other host learns the route.** It writes the MAC and its host into the kernel, and sends packets for it there.

A host knows every VM of its networks this way. So it never floods a packet to find out where a VM is. Only broadcast and
multicast go to all hosts that have the network.

## The routes { #routes }

For whoever knows EVPN, or looks at a reflector:

| Route | For | Contents |
|---|---|---|
| type 2, MAC and IP | each interface | route distinguisher `<VTEP>:<VNI>`, route target `<AS>:<VNI>`, the host as the next hop, and the run of the VM (its epoch) as the sequence number for MAC mobility |
| type 3, multicast | each network on each host | which hosts get the broadcasts |

The local preference is 100, and 50 for the new host of a live migration until the VM runs there.

The agents and the reflectors have to agree on the AS number. Above 65535 it is a four-byte one, which works too.

## Read on

- [Addresses](addresses.md): which address a VM gets, and when it is free again.
- [What the agent does on a host](host.md): the devices, who may send, and what a guest may send.
- [The controller and its leader](controller.md): what happens when it restarts, or loses its records.
- [Trust and security](security.md): what a host that was taken over can do.
- [Limits](limits.md): what is missing, and what can go wrong.
