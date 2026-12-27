---
title: "Settings to choose"
description: "Where the records are, the range of VNIs, passwords, timers and how many of each part to run"
---

# Settings to choose

The [installation](index.md) uses what fits most. This page is for the settings that you may want otherwise. The first one
cannot be changed later. [Chart values](../reference/chart.md) and [Commands](../reference/commands.md) list all of them.

## Where the records are { #records }

The controller records for each interface which host may announce its address, and what was cut off. The records are
`FabricSubject` objects, a counter (`FabricEpoch`) and the Lease by which the controllers elect their leader. All are in
the namespace `ectobase-evpn-system` of one API server:

| Where | What works while it is away | What you have to run |
|---|---|---|
| **the Kubernetes under central** (the default) | VMs run on. No cell starts the VMs of a lost host elsewhere, and no new VM gets an interface | nothing more |
| **an API server of the provider's own** | the same. But it can be up while the Kubernetes under central is away, and then the cells go on recovering | one more API server, with a backup |

Central's ectobase API may be away in both cases: the cells do not need it.

!!! danger "The records cannot be moved, and an old copy must not be restored"

    A record is what keeps a run that was cut off out of the network.

    - Choose before the first VM.
    - Do not restore an old copy while cells have Machines, and never delete a `FabricSubject`. An old copy brings back the
      routes of runs that were cut off since.
    - One fabric has one place for its records. Two installations on the same hosts do not know what the other cut off.

### Use an API server of its own { #own-state }

1. Put a kubeconfig for it into a Secret in `ectobase-providers`, with the key `kubeconfig` and a key for each file that it
   names.
2. Set `controller.state.kubeconfigSecret` to the name of the Secret, and install.
3. Apply there what the controller needs: the namespace, two CRDs, a ServiceAccount and its Role. The kubeconfig has to
   log in as that ServiceAccount, or as somebody with the same Role:

    ```sh
    kubectl --context central -n ectobase-evpn-system get configmap evpn-controller-state \
      -o jsonpath='{.data.state\.yaml}' | kubectl --kubeconfig <that API server> apply -f -
    ```

The first start also needs the Kubernetes under central. If that has records of this fabric already, the controller refuses
to run and names them. If the fabric really begins anew, delete the `FabricEpoch` there. While that Kubernetes does not
answer, or forbids the question, the controller waits and logs `not serving yet`.

If an old copy was restored after all, a cell whose record is missing is refused (`NOT_DELEGATED`) until its Machine is
assigned anew.

## The range of VNIs { #vni-range }

Each `Network` gets a number, its VNI, from `controller.flags.vni-range`. The default is 10000-65535, and the largest range
is 1-65535. Leave out what something else uses on the network between the hosts, and else take as many as you can: a large
range costs nothing.

The number of a deleted network is free at once. In a large range the next network hardly ever gets it. In a range of ten
it does at least one time in ten, and a host that still has a VM of the old network then keeps the new one
[waiting](../operate/troubleshoot.md#vni-in-use).

## How many of each part { #replicas }

| Part | Run | Why |
|---|---|---|
| route reflector | 2, on two nodes | with one, its failure together with the controller's is an outage |
| controller | 2, on two nodes | if nobody announces the routes for 30 seconds, the hosts drop them. The other one takes over before that when the leader's process or node is gone |
| agent | 1 on each host | – |

A second controller has a price. It announces nothing while it stands by, so a reflector that restarts waits for it, for
`deferral-time` (30 seconds), before it sends anything. Traffic goes on meanwhile. With two reflectors the hosts get their
updates from the other one.

List every address that a controller may have in `rr.flags.originator`. A reflector takes routes from nobody else.

## Passwords { #passwords }

| Password | Who has it |
|---|---|
| of the clients | the reflectors and every agent |
| of the originators | the reflectors and the controllers, and **no host** |

- They have to differ, and each is one line of at most 80 bytes. Use both or none.
- **Yours, from Secrets:** `bgpPasswords.existingSecrets`, as in the installation. Take this whenever the parts are in more
  than one release or cluster, and with Argo CD or whatever else renders the chart with `helm template`: it would draw new
  passwords each time. The Secret of the originators has to be in `ectobase-providers` too.
- **Generated:** without that setting the chart makes both once, and keeps them through updates. It fits only if one release
  has all three parts.
- **None:** `bgpPasswords.insecure: true`, for tests. Whoever reaches a reflector from a host's network then gets all routes,
  and from a controller's address can announce any. It has to be a real bool: the string `"false"` is refused.

**GTSM** also refuses packets from further away than `ttl-security-hops` hops. 1 means directly connected. Set it for all
three parts or for none: one without it gets no session from a reflector that has it.

## Timers { #timers }

| Flag | Of | Default | What it decides |
|---|---|---|---|
| `bgp-graceful-restart-time` | controller | 30 s | how long the reflectors keep the routes of a leader that is gone, and so how long [a cut can take](../operate/lost-host.md#how-long) after a change of the leader |
| `bgp-hold-time`, `bgp-keepalive` | controller | 9 s, 3 s | how soon the reflectors notice that its node is dead |
| `hold-time`, `keepalive` | reflector | 90 s, 30 s | how soon a host notices a dead reflector, and the other way round. The installation sets 9 and 3 |
| `graceful-restart-time` | reflector, agent | 120 s | how long both keep the routes of a reflector that is gone. The same for both |
| `deferral-time` | reflector | 30 s | how long at most it waits for the controllers' routes after a start |
| `resync-interval` | controller | 10 s | how often it goes through all grants and routes again |
| `collect-interval` | controller | 1 min | how often it looks for addresses and records of Machines that are gone |
| `cell-api-qps`, `cell-api-burst` | controller | 50, 100 | requests to the API of each cell. Each cell has a budget of its own |

A dead reflector is noticed by a connected controller in 9 seconds with the default as well: the shorter of both sides
counts.

## The rest

- **AS number** (`asn`, 65000): any from 1 to 4294967295, and the same for all three parts.
- **Queues of a tap** (`node.flags.tap-queues`, 1): one number for every interface of a host. It has to be what the hypervisor
  opens.
- **Name of the fabric** (`fabric`, `default`): the same for the controller, the agents, the label of the cells and the
  selector of the class. A plain string of at most 64 characters.
- **`controller.flags.provider-lease-namespace`** has to equal the flag of that name of ectobase's controller manager.

### What the one who installs may do { #who-installs }

The chart looks up a few objects, to fail early. Whoever installs or updates it has to be allowed to `get`

- the Namespace `kube-system`;
- in `ectobase-providers`, the Issuer `ectobase-provider-ca`, or the Secret `<release>-controller-cells` without cert-manager;
- in the namespace of the release, the Secrets `<release>-bgp-clients` and `<release>-bgp-originators`, if the passwords are
  generated.
