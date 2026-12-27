---
title: "Install"
description: "Reflectors and the controller in central, the agent on the hosts, and the class that users name"
---

# Install

The provider has three programs, and one chart for all:

| Program | Where | What it does |
|---|---|---|
| route reflector | two nodes in central | passes the routes on to all hosts |
| controller | in central | gives out addresses, and announces where each VM is |
| agent | in the cell, on each host | makes the interfaces of the VMs, and follows the routes |

You need central and a cell, and hosts and a network that [have what this provider needs](requirements.md). The commands
call their contexts `central` and `cell-a`, as ectobase's guide does. Run them in a checkout of this repository:

- With [images that you built](https://ectobase.dev/operate/install/#build-from-source), add
  `--set image.tag=<revision>` to each `helm` command.
- With a [release](https://github.com/ectobase/ectobase-provider-evpn/releases), use the chart
  `oci://ghcr.io/ectobase/charts/ectobase-provider-evpn --version <version>` in place of the directory.

The example has two nodes in central, `central-1` with 10.0.1.1 and `central-2` with 10.0.1.2, and hosts in 10.0.0.0/24.

!!! danger "Decide before the first VM where the records are"

    The controller keeps on record who has which address. By default that is in the Kubernetes under central. **While its
    kube-apiserver is away, no cell can start the VMs of a lost host elsewhere**, if they have an interface of this
    provider. Another API server can hold the records instead. They cannot be moved later.
    [Where the records are](settings.md#records) helps to decide.

## 1. Make two passwords { #passwords }

They protect the BGP sessions. The hosts get only the first one, so that no host can pass for a controller. The chart can
generate passwords, but each installation of it makes others, so make them yourself:

```sh
for c in central cell-a; do
  kubectl --context $c create namespace ectobase-evpn-system
done
(umask 077; openssl rand -hex 16 | tr -d '\n' > clients; openssl rand -hex 16 | tr -d '\n' > originators)
kubectl --context central -n ectobase-evpn-system create secret generic bgp-clients --from-file=password=clients
kubectl --context cell-a  -n ectobase-evpn-system create secret generic bgp-clients --from-file=password=clients
kubectl --context central -n ectobase-evpn-system create secret generic bgp-originators --from-file=password=originators
kubectl --context central -n ectobase-providers   create secret generic bgp-originators --from-file=password=originators
rm clients originators
```

## 2. Install the route reflectors { #reflectors }

Each one is a release of its own, so that an update can restart one while the other goes on.

1. Write `evpn-rr.yaml`:

    ```yaml
    bgpPasswords:
      existingSecrets: {clients: bgp-clients, originators: bgp-originators}
    controller:
      enabled: false
    node:
      enabled: false
    rr:
      flags:
        clients: [10.0.0.0/24]              # the networks of the hosts
        originator: [10.0.1.1, 10.0.1.2]    # every node that a controller may run on
        hold-time: 9                        # find a dead host or reflector in 9 seconds, not in 90
        keepalive: 3
    ```

2. Install it once for each node:

    ```sh
    for n in 1 2; do
      helm --kube-context central install evpn-rr-$n deploy/helm/ectobase-provider-evpn \
        -n ectobase-evpn-system -f evpn-rr.yaml --set "rr.nodeSelector.kubernetes\.io/hostname=central-$n"
    done
    ```

3. See that both run:

    ```sh
    kubectl --context central -n ectobase-evpn-system get pods -o wide
    ```

For a test one is enough. In production you want two: then one can restart or fail, and no VM loses a connection.

## 3. Install the controller { #controller }

1. Mark the nodes that it may run on:

    ```sh
    kubectl --context central label node central-1 central-2 evpn.ectobase.dev/controller=true
    ```

2. Write `evpn-central.yaml`:

    ```yaml
    certManager:
      enabled: true
    bgpPasswords:
      existingSecrets: {clients: bgp-clients, originators: bgp-originators}
    controller:
      replicas: 2                       # one leads, the other stands by
      nodeSelector: {evpn.ectobase.dev/controller: "true"}
      flags:
        rr: [10.0.1.1, 10.0.1.2]        # the reflectors
        # fabric-mtu: 9000              # the MTU between the hosts, if it is not 1500
        # vni-range: 10000-65535        # if something else uses VXLAN there
    rr:
      enabled: false
    node:
      enabled: false
    ```

    `certManager.enabled` lets cert-manager issue the certificate with which the controller reaches the cells. With a PKI
    of your own, leave it out and fill the Secret that [the chart's values](../reference/chart.md) describe, before you
    install. A renewed certificate needs no restart.

3. Install it in another namespace than `ectobase-providers`. The controller itself runs there, but whatever registers
   a provider must not:

    ```sh
    helm --kube-context central install evpn deploy/helm/ectobase-provider-evpn \
      -n ectobase-evpn-system -f evpn-central.yaml
    ```

    If the Issuer or the Secret with the certificate is missing, the installation fails and says so. If it ends with
    `forbidden`, you may not read what it [looks up](settings.md#who-installs).

4. Let an update replace the controllers one after the other. Each takes a port of its node, so Kubernetes could not start
   a new one beside it:

    ```sh
    kubectl --context central -n ectobase-providers patch deployment evpn-controller --type=merge \
      -p '{"spec":{"strategy":{"rollingUpdate":{"maxSurge":0,"maxUnavailable":1}}}}'
    ```

    You do this once. It stays through later updates.

5. See that central takes it for ready:

    ```sh
    kubectl --context central wait networkplugin/evpn.ectobase.dev --for=condition=Ready --timeout=5m
    ```

## 4. Install the agent on the hosts { #agent }

1. Write `evpn-cell.yaml`:

    ```yaml
    bgpPasswords:
      existingSecrets: {clients: bgp-clients, originators: bgp-originators}
    controller:
      enabled: false
    rr:
      enabled: false
    node:
      nodeSelector: {ectobase.dev/host: "true"}
      tolerations:
        - {key: ectobase.dev/host, operator: Exists, effect: NoSchedule}
      flags:
        rr: [10.0.1.1, 10.0.1.2]
    ```

    The chart wants the names of both Secrets. The cell does not have the second one, and nothing there reads it.

2. Install it in the cell. The definitions of the provider's objects belong in central only, so leave them out:

    ```sh
    helm --kube-context cell-a install evpn-hosts deploy/helm/ectobase-provider-evpn \
      -n ectobase-evpn-system -f evpn-cell.yaml --skip-crds
    ```

3. See that the agents run, and that each has a session with both reflectors:

    ```sh
    kubectl --context cell-a -n ectobase-evpn-system rollout status daemonset/evpn-hosts-node
    kubectl --context cell-a -n ectobase-evpn-system logs -l app.kubernetes.io/component=node -c node --tail=-1 \
      --prefix | grep 'Peer Up'
    ```

    If there is no such line, see [No session with a reflector](../operate/troubleshoot.md#session).

## 5. Say which cells the fabric spans { #cells }

The provider serves only cells with this label. `default` is the name of the fabric (`flags.fabric` of the controller and
of the agent):

```sh
kubectl --context central label computecell cell-a evpn.ectobase.dev/fabric=default
```

## 6. Make the class { #class }

Users name it in the interfaces of their VMs:

```sh
kubectl --context central apply -f - <<EOF
apiVersion: networking.ectobase.dev/v1alpha1
kind: NetworkAttachmentClass
metadata:
  name: evpn
spec:
  plugin: evpn.ectobase.dev
  selectors:
    - cel:
        expression: 'plugin.attributes["evpn.ectobase.dev/fabric"].string == "default"'
  liveMigration: true
  deviceKinds: [TAP]
EOF
```

Check that [central and the hosts see the provider](https://ectobase.dev/operate/providers/#check-both-sides). Then
[make a network](../use/index.md).

## Add a cell or a host later { #more }

- **A host of a cell that is there** gets its agent by itself, once its node has the label `ectobase.dev/host`. Its
  address has to be in one of the networks of `rr.flags.clients`.
- **Another cell** needs the passwords (step 1, only the first one), the agent (step 4) and the label (step 5). Add the
  networks of its hosts to `rr.flags.clients`, and [update the reflectors](../operate/index.md#update) one after the
  other. The controller finds the cell by itself.
