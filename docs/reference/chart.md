---
title: "Chart values"
description: "Every value of the provider's Helm chart, with its default"
---

# Chart values

The chart [`ectobase-provider-evpn`](https://github.com/ectobase/ectobase-provider-evpn/tree/main/deploy/helm/ectobase-provider-evpn)
installs the controller and the reflectors in central, and the agent in a cell. All three are on by default: turn off what does not
belong there. [Install](../install/index.md) has the values to begin with, and [Commands](commands.md) explains the flags.

This is its `values.yaml`:

```yaml
--8<-- "deploy/helm/ectobase-provider-evpn/values.yaml"
```
