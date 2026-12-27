---
title: "Operate"
description: "Updates in the right order, and changes to passwords, VNIs, addresses and hosts"
---

# Operate

The provider needs little care. Update its parts in the right order, and plan the changes on this page. For what goes wrong
there are pages of their own: [a lost host](lost-host.md), [outages](outages.md), and
[when something is wrong](troubleshoot.md), by symptom.

## Update { #update }

Running VMs keep their network through all steps, if you do them in this order and wait after each. The names are those of the
[installation](../install/index.md).

1. **The CRDs**, which Helm installs once and never updates. Apply them to the Kubernetes under central, and also to the API
   server of the [records](../install/settings.md#records) if it is another one:

    ```sh
    kubectl --context central apply -f deploy/helm/ectobase-provider-evpn/crds/
    ```

2. **The first reflector:**

    ```sh
    helm --kube-context central upgrade evpn-rr-1 deploy/helm/ectobase-provider-evpn \
      -n ectobase-evpn-system -f evpn-rr.yaml --set "rr.nodeSelector.kubernetes\.io/hostname=central-1"
    kubectl --context central -n ectobase-evpn-system rollout status deployment/evpn-rr-1-rr
    ```

    Then wait a minute. With a second controller that stands by, the reflector sends nothing for its first 30 seconds, and no VM
    can be cut off in that time.

3. **The second reflector**, in the same way.

    !!! warning "Never both at once"

        If both restart while no controller is there, VMs on different hosts lose their connection. If one release has both
        reflectors (`rr.replicas: 2`), `helm upgrade` restarts them together. Make sure then that a controller runs, and do
        not update that in the same step.

4. **The controllers:**

    ```sh
    helm --kube-context central upgrade evpn deploy/helm/ectobase-provider-evpn \
      -n ectobase-evpn-system -f evpn-central.yaml
    kubectl --context central -n ectobase-providers rollout status deployment/evpn-controller
    ```

    If the new pod stays `Pending` for want of free ports, step 4 of
    [the controller's installation](../install/index.md#controller) was left out. Do it now.

5. **The agents.** They restart one host after the other, and the VMs do not notice:

    ```sh
    helm --kube-context cell-a upgrade evpn-hosts deploy/helm/ectobase-provider-evpn \
      -n ectobase-evpn-system -f evpn-cell.yaml
    ```

## Change the passwords { #passwords }

A session with an old password at one end does not come up. So change them when a short interruption does not hurt, and keep it
short:

1. Replace the four Secrets of [the installation](../install/index.md#passwords). With generated passwords, delete both Secrets
   instead and run `helm upgrade`.
2. Restart all parts, one right after the other:

    ```sh
    kubectl --context central -n ectobase-evpn-system rollout restart deployment/evpn-rr-1-rr deployment/evpn-rr-2-rr
    kubectl --context central -n ectobase-providers rollout restart deployment/evpn-controller
    kubectl --context cell-a -n ectobase-evpn-system rollout restart daemonset/evpn-hosts-node
    ```

3. See that the sessions are back: each agent and the leader log [`Peer Up`](troubleshoot.md#session) for both reflectors.

A host goes on with what it has until its session is back. New VMs and moves wait that long.

## Change the range of VNIs { #vni-range }

Set `controller.flags.vni-range` and update the controller. A network that is there keeps its number, inside of the new range or
not. New networks get theirs from the new one. If networks waited with `VNIRangeExhausted`, they go on within 30 seconds.

## Change the MTU { #mtu }

`controller.flags.fabric-mtu` counts for networks that are made after the change. The others keep what they have. Before you lower
the MTU between the hosts, look at `status.mtu` of all networks: it has to be at least 50 below.

## Change a host's address in the fabric { #vtep }

The agent refuses to start with another address while the host has interfaces.

1. [Drain the host](https://ectobase.dev/operate/remove-host/#removing-a-host), step 1.
2. Change the address on the host, in `storageAddresses` of the cell's values, and in `node.flags.vtep-address` if you set it.
3. Restart the agent, or the host.

## Take a host away { #remove-host }

1. [Drain and remove the host](https://ectobase.dev/operate/remove-host/).
2. If the machine goes on for something else, stop the agent there: remove the label `ectobase.dev/host` from its node.
3. The devices went with the last VM. If something is left, or the host is to forget all, delete it:

    ```sh
    nft delete table bridge ectobase-evpn
    rm -r /var/lib/ectobase-evpn
    ```

## Remove the provider { #remove }

Follow [Removing a provider](https://ectobase.dev/operate/change-providers/#removing-a-provider): the Machines go first, as only
the controller can let go of their interfaces. For this provider that means:

1. Delete the Machines with an interface here, and then the networks.
2. Uninstall the releases: `evpn-hosts` in each cell, then `evpn`, `evpn-rr-1` and `evpn-rr-2` in central.
3. Delete the NetworkPlugin. **No update or uninstall does that**, because every grant names it by its UID:

    ```sh
    kubectl --context central delete networkplugin evpn.ectobase.dev
    ```

4. Delete the class, the label of the cells, the CRDs of the group `evpn.ectobase.dev` and the namespace
   `ectobase-evpn-system`.
