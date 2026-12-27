---
title: "Commands"
description: "The programs of the provider and their flags"
---

# Commands

The chart sets the flags from `controller.flags`, `rr.flags` and `node.flags` ([Chart values](chart.md)), and those with paths
inside of its pods by itself. These are all flags of each program.

## ectobase-evpn-controller

It runs in central, gives out addresses and announces the routes.

```text
--8<-- "docs/reference/ectobase-evpn-controller.txt"
```

## ectobase-evpn-rr

It passes the controllers' routes on to the hosts.

```text
--8<-- "docs/reference/ectobase-evpn-rr.txt"
```

## ectobase-evpn-node

It runs on each host and makes its interfaces.

```text
--8<-- "docs/reference/ectobase-evpn-node.txt"
```
