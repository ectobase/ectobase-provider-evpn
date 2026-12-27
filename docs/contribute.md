---
title: "Contribute"
description: "Build and test the provider, and where the rules for a change are"
---

# Contribute

The rules are those of ectobase: [Conventions](https://ectobase.dev/contribute/conventions/),
[Testing](https://ectobase.dev/contribute/testing/), [Continuous integration](https://ectobase.dev/contribute/ci/),
[Dependencies](https://ectobase.dev/contribute/dependencies/) and [Release](https://ectobase.dev/contribute/releasing/).
This page has what is different here.

This provider is a [demonstration](index.md). A change that makes it clearer or more correct is welcome. One that makes it
a bigger dataplane mostly is not, so open an issue first.

## Build and test

[Nix](https://nixos.org/download/) brings every tool:

```sh
nix develop
make build lint
make test
```

`make test` needs no root, but it has to be allowed to make a user namespace: the tests of devices, DHCP and packets run as
root of a network namespace of their own (`unshare -rn`). Ubuntu forbids that by default. This allows it until the next
restart:

```sh
sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0
```

The kernel modules of [the hosts](install/requirements.md#hosts) have to be loaded too. The tests with `br_netfilter` are
skipped without that module.

`make ci` lists what CI runs, and `make ci GROUP=<name>` runs a group as CI does. All but `vm` run on each pull request that
is ready for review.

### The end-to-end test { #vm }

It runs once a week in CI, as the group `vm`. It has two hosts with real guests, in VMs of their own, with a reflector and the
controller in a third one. The hosts have `br_netfilter` and a NAT rule for the VMs, as Kubernetes nodes do. It checks DHCP,
separate networks with the same addresses, a restart of the reflector, a live migration and a lost host.

On your machine the three are NixOS VMs. On GitHub they are containers with a systemd and a network of their own, and the
script is the same. A runner of GitHub is a VM itself: with VMs as hosts the guests would be three levels deep, and with an
AMD processor they are too slow there.

Containers share the kernel of the runner. So CI does not test a move between two kernels, each with its own KVM and clock,
or that the kernel of NixOS has what the agent needs: it is Ubuntu's, with the modules loaded before. Every check of the
test runs in both. **Run it on your own machine before a release, and before you change what a host does with packets.**

It needs `/dev/kvm` with nested virtualization, about 10 GiB of memory, and checkouts of
[core](https://github.com/ectobase/ectobase) and of the
[Cloud Hypervisor provider](https://github.com/ectobase/ectobase-provider-cloud-hypervisor) beside this one:

```sh
make test-vm      # or with CORE_DIR=<path> CH_DIR=<path>
```

`make ci GROUP=vm` fetches both by itself: core at the commit of `go.mod`, and the newest one of the other.

### What to run after a change { #after-a-change }

| You changed | Run |
|---|---|
| `api/`, a flag, the controller's rights or `go.mod` | `make generated` |
| the chart | `make chart-golden`, and read the diff. Then `make test-chart` |
| an image, or how the chart starts one | `make test-images kind-smoke`. They need Docker |
| what a host does with packets | `make test-vm` |
| a page | `nix run .#docs-serve` to see it, and `nix build .#docs` to check the links |

## Where things are

| Path | What is in it |
|---|---|
| `pkg/controller` | networks, addresses, and what it does for core's grants |
| `pkg/fabric` | the records, the leader's routes and cutting off: `NetworkRuntime` of ERI |
| `pkg/speaker`, `pkg/rr`, `pkg/routes` | the BGP sessions, the reflector, and the EVPN routes |
| `pkg/node` | the agent: `NetworkPlugin` of ERI |
| `pkg/dataplane`, `pkg/dhcpd` | the devices, filters and nftables table, and the DHCP server |
| `pkg/ipam` | picking addresses |
| `api/` | the kinds of `evpn.ectobase.dev` |
| `cmd/` | the three programs |
| `deploy/` | the chart, the controller's rights, and the systemd units |
| `test/` | tests of several parts together |

Both halves pass ectobase's conformance suite, which `make test` runs.

## Follow core { #follow-core }

The workflow `bump-core` opens a pull request that moves [core](https://github.com/ectobase/ectobase), at once when core is
released, and each Monday to its newest commit. There is one such pull request, and a newer run updates it. By hand:

```sh
make bump-core generated REV=<a commit of core>
```

This changes `go.mod` and the flake's input together. `go.mod` names a commit of core, also for a release.
To build against a checkout of core beside this one, run
`make dev-workspace` ([Work across the repositories](https://ectobase.dev/contribute/repositories/)).

## Images of main { #images }

The workflow `images` publishes the images of the newest commit of `main`, with its short hash as the tag. The
[end-to-end tests](https://e2e.ectobase.dev) pull them. They are not releases, and are deleted after 30 days:
[Images of main](https://ectobase.dev/contribute/ci/#images).
