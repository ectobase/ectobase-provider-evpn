---
icon: lucide/network
title: "Home"
description: "Networks for ectobase's VMs across hosts, with BGP EVPN and VXLAN. A simple demonstration dataplane."
hide:
  - navigation
  - toc
---

<div class="ectobase-hero" markdown="1">
<div class="ectobase-hero__content" markdown="1">

# Networks with EVPN

Private networks for the VMs of [ectobase](https://ectobase.dev), across all hosts of a fabric. A VM keeps its address
when it moves, and a lost host is cut off without its help.

[Install :material-arrow-right:](install/index.md){ .md-button .md-button--primary }
[Use](use/index.md){ .md-button }

</div>
<div class="ectobase-hero__logo" markdown="1">

![The logo of ectobase, an octopus in an astronaut's helmet](assets/logo.svg)

</div>
</div>

!!! warning "A demonstration, not a production dataplane"

    This provider is right and small, and its [limits](how-it-works/limits.md) are written down. Take it to try ectobase,
    and to learn how a network provider works. It is not meant for production: a production dataplane keeps its own state
    at the edge, as OVN does, and brings the hosts in line with it after an outage.

    ectobase itself is a prototype too. [Status and limits](https://ectobase.dev/get-started/status/) says what works.

## What it does

| You get | You do not get |
|---|---|
| a private layer 2 network for each `Network`, also with the same addresses as another one | a gateway, routing between networks, NAT or a way to the internet |
| IPv4 addresses by DHCP, which stay with the VM | IPv6, DNS, addresses that the guest chooses |
| VMs that reach each other across hosts and cells | a connection to EVPN switches: only hosts take part |
| live migration that keeps the address | security groups |
| a lost host that is cut off at all others | virtio in user space, VF or vDPA devices |

## The pieces

```mermaid
flowchart TB
  subgraph central
    c["controller<br/>addresses, routes"]:::central
    r["two route reflectors"]:::central
  end
  subgraph h1["host 1"]
    a1["agent"]:::cell
    v1["VM"]:::host
    b1["bridge and<br/>VXLAN device"]:::cell
  end
  subgraph h2["host 2"]
    a2["agent"]:::cell
    v2["VM"]:::host
    b2["bridge and<br/>VXLAN device"]:::cell
  end
  n["network between the hosts"]:::neutral
  c -- "routes" --> r
  r -- "BGP" --> a1
  r -- "BGP" --> a2
  a1 -- "sets up" --> b1
  a2 -- "sets up" --> b2
  v1 --- b1
  v2 --- b2
  b1 -- "VXLAN" --- n
  b2 -- "VXLAN" --- n
  classDef central fill:#FFE4D0,stroke:#D95F0E,color:#042D31
  classDef cell fill:#CFF1EC,stroke:#0D8A88,color:#042D31
  classDef host fill:#DCE9F5,stroke:#3F6E9A,color:#042D31
  classDef neutral fill:#EEF3F3,stroke:#647F84,color:#042D31
```

Only the controller announces where a VM is. The hosts listen, and never announce anything. [How it works](how-it-works/index.md)
goes on from here.

## What you need

- An [ectobase](https://ectobase.dev/operate/install/) with a cell. The provider has a half in central and one on each host.
- Hosts with Linux 5.18 or later that reach each other over IPv4, and two machines for the route reflectors.
  [What the fabric and the hosts need](install/requirements.md) has the whole list.
