---
title: "Without the chart"
description: "The reflector and the agent as systemd units, and what manifests of your own have to give each part"
---

# Without the chart

Each part can also run in another way, whatever the others do. Read this if your hosts or reflectors are plain Linux
machines, or if you write manifests of your own. [Install](index.md) has the order of the steps, and it stays the same.

## The reflector and the agent with systemd { #systemd }

[deploy/systemd](https://github.com/ectobase/ectobase-provider-evpn/tree/main/deploy/systemd) has a unit for each. The
end-to-end test runs them. The agent's also loads the kernel modules. There is none for the controller, which needs only
kubeconfigs and can run anywhere.

1. Put the binary into `/usr/bin` (`make binaries` builds all three), and the unit into `/etc/systemd/system`.
2. Write the password files: one line each, readable by root only.
3. Change `ExecStart` to your addresses.
4. `systemctl enable --now ectobase-evpn-rr`, or `ectobase-evpn-node` on a host.

**Do not run the agent with `ProtectKernelTunables=yes`.** It sets the sysctls of its own devices. Leave
`KillMode=process` as it is: a stop then ends only the agent, and the devices and the VMs stay.

## The agent in a pod of your own { #agent-pod }

| It needs | Why |
|---|---|
| `hostNetwork: true` | the devices belong into the host's network, where the hypervisor opens them |
| `NET_ADMIN` and `NET_RAW`, and nothing more | devices, filters and nftables, and the packets of DHCP |
| `/dev/net/tun` | the interfaces of the VMs |
| the host's `/proc/sys/net`, writable, at another path that `--sysctl-dir` names | a container cannot have it writable at its own place |
| the host's `/var/lib/ectobase-evpn` | the record of the interfaces. Without it the agent no longer knows its interfaces after a restart |
| the host's `/run/ectobase/plugins` | the computelet finds the agent's socket there. Put no other socket into it |
| the [kernel modules](requirements.md#hosts) | the chart loads them in a privileged init container |
| one pod on each host, never two | an update must not start a second one beside the first |

## The controller { #controller }

- **Rights:** apply [deploy/rbac/ectobase-evpn-controller.yaml](https://github.com/ectobase/ectobase-provider-evpn/blob/main/deploy/rbac/ectobase-evpn-controller.yaml).
  It is the chart's own, rendered for a release `ectobase-evpn` in `ectobase-evpn-system`. Change the names if yours differ.
- **CRDs:** apply `config/crd/bases` to the Kubernetes under central.
- **A fixed address** of its own for each replica, as `--bgp-local-address` and `--router-id`, which the reflectors have as
  `--originator`. A controller with the `--router-id` of the one before it does not see that one's routes, and a Fence would
  not wait for them.
- **Registration.** Central takes what a provider says only from
  [the identity that is registered](https://ectobase.dev/operate/providers/#provider-identities). Run this as an operator,
  and again whenever the ServiceAccount was made anew:

    ```sh
    ectobase-evpn-controller --register=ectobase-evpn-controller --kubeconfig=<central>
    ```

- **Health:** `/healthz` and `/readyz` on `--health-probe-bind-address` say that the process runs, and nothing else.
  The reflector and the agent have no such port, and end when they cannot go on.
