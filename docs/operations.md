# Operating the evpn provider

This document covers deployment, host requirements, configuration, RBAC,
the trust model, leader election, failure behaviour and the known gaps.
The design is in the provider's spec; the README has an overview.

## Deployment

The provider has three parts:

| Part | Where | Count |
|---|---|---|
| `ectobase-evpn-rr` | two machines that the hosts and the controllers can reach | 2 recommended |
| `ectobase-evpn-controller` | against central's kube-apiserver | 1 or more replicas, leader-elected |
| `ectobase-evpn-node` | every hypervisor host, next to core's computelet | 1 per host |

Two deployment models are supported. Either one is valid for each part:

- **systemd on bare hosts.** The example units are in `deploy/systemd`:
  - `ectobase-evpn-rr.service`;
  - `ectobase-evpn-node.service`.

  The end-to-end test (`make test-vm`) runs both of these units unchanged
  except for `ExecStart`. There is no controller unit: the controller
  needs only a kubeconfig for central, and it can run anywhere that
  reaches central and the reflectors.
- **Kubernetes.** The Helm chart
  [deploy/helm/ectobase-provider-evpn](../deploy/helm/ectobase-provider-evpn)
  (images `ghcr.io/ectobase/ectobase-evpn-{controller,rr,node}`, `make
  images`) installs the CRDs (`crds/`, copied from `config/crd/bases` by
  `make generate`; Helm installs them but never upgrades them: apply
  `crds/` before an upgrade), the controller (Deployment with its RBAC,
  in `controller.namespace`, default `ectobase-providers`: see
  [Steps](#steps), step 2),
  the reflectors (Deployment, host network, one per node) and the agent
  (DaemonSet). Every flag is a `flags` value at the binary's default; the
  addresses default to the node's IP. A render fails, naming the value,
  without `controller.flags.rr`, `node.flags.rr`, `rr.flags.clients` and
  `rr.flags.originator` (of an enabled component): the binaries refuse to
  start without them.

  **Passwords.** By default the chart generates both TCP-MD5 passwords (32
  random letters and digits) into the Secrets `<release>-bgp-clients` and
  `<release>-bgp-originators` (key `password`), once: `helm upgrade` reads
  them back (`lookup`) and keeps them. To draw new ones, delete both
  Secrets, `helm upgrade`, then restart the reflectors, the controller and
  the agents. `lookup` needs a live cluster: `helm template`, and GitOps
  tools that render with it such as Argo CD or kustomize's `helmCharts`,
  see no Secrets and draw new passwords at every render, so each sync
  replaces them. With those tools, use
  `bgpPasswords.existingSecrets.{clients,originators}`: Secrets of your
  own (both or neither), made outside the chart; the originators' one
  also in `controller.namespace`, where the chart puts its own copy of
  the generated one. Unauthenticated
  sessions need `bgpPasswords.insecure: true` (tests only; the release
  notes warn). It must be a bool: the render fails on anything else,
  such as `--set-string bgpPasswords.insecure=false`.

  **Probes, resources, seccomp.** Every pod runs with
  `seccompProfile: RuntimeDefault` and every container has `resources`
  (values `<component>.resources`, the init container's
  `node.initResources`). The controller has a liveness (`/healthz`) and a
  readiness (`/readyz`) probe on `--health-probe-bind-address`. The
  chart's default (`controller.flags.health-probe-bind-address: ""`) is
  `$(HOST_IP):8091` with `hostNetwork`, the node's own address rather
  than every address of the node, else `:8091`. The reflectors and the
  agents have none: a reflector's port takes TCP-MD5 from its clients'
  prefixes, so a kubelet probe from the node's address is dropped, and
  the agent serves only a unix socket. Both exit on a fatal error, and
  Kubernetes restarts them.

  A pod of the agent needs the following, which the chart's DaemonSet
  gives it:
  - `hostNetwork: true`. The taps, bridges and VXLAN devices must be in
    the host's network namespace, where cloud-hypervisor opens the taps,
    and the BGP session leaves from the VTEP address.
  - The capabilities `NET_ADMIN` (links, FDB, neighbours, tc, tap
    creation, its nftables table) and `NET_RAW` (the DHCP servers'
    packet sockets). The chart drops every other one, with
    `allowPrivilegeEscalation: false`.
  - A writable `/proc/sys/net`. Kubernetes mounts `/proc/sys` read-only
    unless the pod is privileged, and runc refuses any mount inside
    `/proc` (the pod does not start), so the chart mounts the host's
    `/proc/sys/net` at `/host/proc/sys/net` and sets `--sysctl-dir` to
    it. With `hostNetwork` those are the host's sysctls.
  - Access to `/dev/net/tun`.
  - The kernel modules listed under [Host requirements](#host-requirements).
    The chart's init container (privileged) loads those not loaded yet
    (no `/sys/module/<name>`) with `modprobe`, from the host's module
    directory `node.modulesPath` (default `/lib/modules`) mounted at
    `/lib/modules`. On NixOS the modules are under
    `/run/booted-system/kernel-modules/lib/modules` and link into the
    store: set `node.modulesPath` to that and `node.mountNixStore: true`
    (or load them with `boot.kernelModules`). The host's `/nix/store`
    then hides the image's, so the init container runs a static busybox
    `sh` and a static `kmod` (XZ and ZSTD modules) from
    `/opt/ectobase/bin`, outside the store.
    `node.loadModules: false`, or no `node.modules`, drops the init
    container: the host loads them (`/etc/modules-load.d`).
  - The state directory on the host: a `hostPath` for `--state-dir`
    (`/var/lib/ectobase-evpn`). The kernel devices outlive the pod, and
    the agent re-adopts them from `node.json`. Without that file, the
    agent would sweep them on start as devices of no attachment.
  - The socket directory shared with core's computelet: a `hostPath` for
    `/run/ectobase`, where `--endpoint` is. In core's chart set
    `computelet.flags.network-plugin-endpoint` to
    `unix:///run/ectobase/evpn-node.sock` (the agent's `--endpoint`); its
    computelet mounts the same `/run/ectobase`.
  - One pod per host (a DaemonSet), with no rolling-update surge.

  `make test-chart` lints and renders the chart (kubeconform) and
  compares its golden file; the Go tests render it with `helm template`
  (`internal/charttest`, each binary's `TestChartFlags`: every rendered
  flag is the binary's default and every binary flag has a value).
  kubeconform skips the CRDs (no 1.33 schema has them); envtest's
  kube-apiserver loads the same files (`config/crd/bases`, which
  `make test-chart` requires `crds/` to equal) in the tests.
  `make test-images` also runs the init container's script against a fake
  `/sys/module` with an empty `/nix/store` over the image's, and on a
  NixOS host resolves, dry-run loads and decompresses modules through the
  host's module directory with a store that holds only the paths it links
  to. `make kind-smoke` installs the reflector and the agent
  into a kind cluster (the controller needs core's central, so it is
  off): both start, the agent's session comes up with the generated
  passwords, an Attach through the agent's socket makes its devices,
  sysctls and nftables table (gone again with the Detach), and `helm
  upgrade` keeps the passwords.

  A reflector or controller pod also needs a **stable source address**.
  Each reflector lists every controller replica's `--bgp-local-address`
  as an `--originator`, and accepts clients only from its `--clients`
  prefixes. In practice that means `hostNetwork` on pinned nodes, or
  fixed pod or service IPs.

### Steps

1. **CRDs.** Apply `config/crd/bases` to central's kube-apiserver. There
   are six:
   - `networks`
   - `networkleases`
   - `networkaddressclaims`
   - `networkvniclaims`
   - `fabricsubjects`
   - `fabricepochs`
2. **RBAC and the provider identity.** Apply
   `deploy/rbac/ectobase-evpn-controller.yaml` (rendered from the chart by
   `make rbac`), adjusted to the controller's namespace (see
   [RBAC](#rbac)). Its ServiceAccount, `ectobase-evpn-controller` in
   central's providers' namespace `ectobase-providers` (create the
   namespace first), is the plugin's provider identity. Register it on
   the NetworkPlugin named after the plugin before the controller starts:

   ```yaml
   apiVersion: networking.ectobase.dev/v1alpha1
   kind: NetworkPlugin
   metadata: {name: evpn.ectobase.dev}
   spec:
     identityRef: {name: ectobase-evpn-controller, uid: <the ServiceAccount's UID>}
   ```

   Central admits the controller's Fence entries, the plugin's status and
   its HostProviderStatus reports only from that identity, by name and
   UID (core's `docs/deployment.md`, *Provider identities*): every replica
   runs as it, recreating the ServiceAccount needs a new registration, and
   the controller creates no NetworkPlugin. kube-apiserver must forward
   the user's UID to central. The controller does not implement
   `AssessHosts`: it writes no reports, so leave the NetworkPlugin's
   `spec.hostReadiness` unset.
3. **Reflectors.** Run two.
   - `--router-id`: an IPv4 address; it is also the cluster id.
   - `--clients`: the prefixes the hosts connect from.
   - `--originator`: one per controller replica, each replica's
     `--bgp-local-address`.
   - Optionally the passwords and GTSM (see [Configuration](#configuration)).
4. **Controller.** Set:
   - `--router-id` and `--bgp-local-address`;
   - `--rr`, once per reflector;
   - `--vni-range`, `--fabric` and `--fabric-mtu`;
   - `--namespace` (default `ectobase-evpn-system`);
   - `--provider-lease-namespace` (default `ectobase-system`): the core
     controller manager's `--provider-lease-namespace`.

   The leader serves the NetworkRuntime in-process, on
   `--runtime-endpoint`, and runs core's networkprovider for the network
   plugin `evpn.ectobase.dev`: it prepares that plugin's grants, enforces
   Fences that name `evpn.ectobase.dev` among their enforcers, and renews
   the provider Lease `network-plugin.evpn.ectobase.dev` in
   `--provider-lease-namespace`. While no leader renews it, central marks
   the plugin's Pending grants `ProviderAvailable=False/NoProvider`, and
   their Machines show `NetworkReady=False/NoProvider`.
5. **Hosts.** Run `ectobase-evpn-node` on each host:
   - with `--vtep-address`, `--rr` and `--fabric` (the controller's);
   - give core's computelet
     `--network-plugin-endpoint=unix:///run/ectobase/evpn-node.sock`
     (core's chart: an entry of the list
     `computelet.flags.network-plugin-endpoint`);
   - make the computelet's `--storage-address` include the
     `--vtep-address` (see [Address fencing](#address-fencing));
   - keep the host's DHCP client and network manager away from `ecto*`,
     `br-*` and `vx-*` (for dhcpcd, use `denyinterfaces`).
6. **Pools.** Label the MachinePools whose hosts run the agent
   `evpn.ectobase.dev/fabric=<--fabric>`: the controller's hooks keep
   `evpn.ectobase.dev` grants on those pools.
7. **Network class.** Create a NetworkAttachmentClass whose `plugin` is
   `evpn.ectobase.dev`, with the selector
   `plugin.attributes["evpn.ectobase.dev/fabric"].string == "<--fabric>"`,
   `liveMigration: true` and `deviceKinds: [TAP]`; a Machine interface
   names it in `className`:

   ```yaml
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
   ```

   Every agent advertises the plugin `evpn.ectobase.dev` through its
   Identity, with the attribute `evpn.ectobase.dev/fabric=<its --fabric>`
   and the device kind `DEVICE_KIND_TAP`. Core's computelet takes one
   `--network-plugin-endpoint` per plugin, so a host may serve evpn beside
   other network plugins, and a Machine may have interfaces of several
   classes.

### Upgrades

Upgrade in this order:

1. **CRDs** (`config/crd/bases`), first: newer controllers write fields
   older CRDs would prune (a lease's `spec.machine`, a FabricSubject's
   `addressFences`).
2. **RBAC** (`deploy/rbac`), with the CRDs: a newer controller may need
   more (this release: `machines` list, `fabricsubjects` watch and
   delete).
3. **Controllers.** Replace the replicas one at a time. Every new leader
   draws a higher token and stamps every FabricSubject before it serves,
   so an old leader still running cannot write after it; the reflectors
   keep the old leader's routes for its graceful-restart time meanwhile.
4. **Reflectors, one at a time.** Wait until the restarted one has its
   sessions back (its clients are synced through the other meanwhile;
   with followers it may withhold updates for `--deferral-time`).
5. **Agents, host by host.** An agent restart keeps running guests
   connected: it re-adopts the taps, guards and bridges from `node.json`
   (and its nftables table with them) and reprograms the FDB once
   synced (the end-to-end test's `AgentRestart` stage). Keep the same
   `--vtep-address`, `--state-dir` and `--tap-queues`.

**Changing `--vni-range`.** A Network keeps the VNI it has
(`status.vni`, set once), inside the range or not. New Networks get VNIs
from the new range only; a VNI is never shared, whatever the ranges,
since its claim (`NetworkVNIClaim`) is cluster-wide. A Network outside a
narrowed range keeps its VNI and its claim until it is deleted, and the
reaping of leaked claims (when the range is exhausted) looks only at the
range. Widening the range ends `VNIRangeExhausted` at the next retry
(30 s).

## Host requirements

- **Kernel modules:**
  - `vxlan` and `bridge`: the fabric devices;
  - `tun`: the taps;
  - `sch_ingress`, `cls_bpf` and `act_gact`: the clsact qdisc, the
    classic-BPF filter and the drop action of the tap guards and of the
    bridges' host drop;
  - `nf_tables`, `nft_ct` and `nft_meta_bridge`: the agent's nftables
    table, which keeps tenant frames out of the host's conntrack and NAT
    (see [br_netfilter, kube-proxy and host firewalls](#br_netfilter-kube-proxy-and-host-firewalls)).
    `nft_ct` pulls in `nf_conntrack`.

  As root the agent's netlink calls autoload them. If module loading is
  blocked, load them beforehand. The example unit does that with
  `ExecStartPre=-/sbin/modprobe …`.
- **Writable sysctls.** The agent writes the following under
  `/proc/sys/net/ipv4/conf/<dev>/` and `/proc/sys/net/ipv6/conf/<dev>/`
  for its own devices:
  - `disable_ipv6`;
  - `arp_ignore`;
  - `rp_filter`;
  - `drop_unicast_in_l2_multicast`.

  Do not run it with `ProtectKernelTunables=yes`, or with a read-only
  `/proc/sys`. The end-to-end test asserts `ProtectKernelTunables=no` on
  the unit.
- **IPv6.** A host booted with `ipv6.disable=1` is supported: the missing
  `ipv6/conf` sysctls count as done. The underlay and the VTEP are IPv4.
- **MTU.** VXLAN over IPv4 adds 50 bytes.
  - The underlay's MTU must be at least the largest Network MTU plus 50.
  - Set the controller's `--fabric-mtu` (default 1500) to the underlay's
    MTU. Networks then get `--fabric-mtu − 50` (default 1450), or a
    smaller `spec.mtu`.
  - The guests learn the MTU from DHCP option 26.
- **Root.** The agent runs as root, or with the capabilities listed under
  [Deployment](#deployment). The example unit has `KillMode=process`, so
  stopping the agent touches nothing but the agent: the taps, bridges,
  FDB and running VMs stay.
- **Devices.** The agent's devices are:
  - `br-<vni>` and `vx-<vni>`, one each per VNI in use on the host;
  - `ecto<11 hex>`, one per attachment.

  The agent marks every device with the ifalias `ectobase-evpn`, and it
  lists, sweeps and deletes only marked devices of canonical names.
  Devices of other software that happen to match the names are left
  alone.

  It also owns one nftables table, `bridge ectobase-evpn` (see below).

### br_netfilter, kube-proxy and host firewalls

A Kubernetes node (kube-proxy and most CNIs), and a Docker host, load
`br_netfilter` with `net.bridge.bridge-nf-call-iptables=1`. The kernel
then hands every IPv4 frame **any** bridge forwards to the host's
iptables and nftables hooks (PREROUTING, FORWARD, POSTROUTING), when
either that sysctl or the bridge's own `nf_call_iptables` is on: the
bridge's option cannot turn it off. Tenant frames between two taps, or
between a tap and `vx-<vni>`, would be tracked by the host's conntrack
and rewritten by its NAT rules: kindnet's `MASQUERADE`, for one,
rewrote a guest's source to the node's address, and the other guest's
reply had no route.

**What the agent does.** It keeps its own nftables table, programmed
through netlink (no `nft` or `iptables` binary):

```
table bridge ectobase-evpn {
  set bridges { type ifname; elements = { "br-100", … } }
  chain prerouting {
    type filter hook prerouting priority -300;
    meta ibrname @bridges notrack
  }
}
```

The chain runs on the bridge's prerouting hook before the bridge's
conntrack (-200) and before `br_netfilter` (0), for every frame one of
the agent's bridges receives, on any port. An untracked packet gets no
conntrack entry, and NAT acts only on tracked flows, so no NAT rule
matches tenant traffic: iptables-legacy, iptables-nft or nftables alike.
They share the kernel's one conntrack and its NAT core, which passes a
packet without a conntrack entry (iptables-legacy's `nat` table too:
`iptable_nat` hooks into the same core). IPv6 likewise
(`bridge-nf-call-ip6tables`). The host's conntrack table no longer
fills with tenant flows either, while the underlay's VXLAN datagrams
are tracked as before. Other bridges (Docker's, a CNI's) are
not in the set, and no sysctl changes: other workloads depend on the
global one. Guests cannot reach Services through kube-proxy's DNAT
either, which suits a tenant L2.

The namespace tests (`TestHostNetfilterLeavesTenantsAlone`,
`TestHostNetfilterLeavesTenantIPv6Alone`) prove it with br_netfilter on
and a masquerade rule: guests keep their addresses on one bridge and
across VXLAN (IPv6 on one bridge), and no tenant flow is tracked, while
another bridge's guests are still masqueraded and tracked, and so is the
underlay's VXLAN. In the VM test both
hosts have br_netfilter on and a masquerade rule for the tenants' CIDR,
in iptables-nft on one and in a native nftables table on the other; the
rules never match. The test kernels have no iptables-legacy
(`ip_tables`), so that one is covered by the argument above only.

**Its lifetime** is the devices'. The table comes with the first VNI,
holds exactly the agent's marked `br-<vni>` bridges, and goes with the
last VNI. Every `EnsureVNI` (each attachment change, and the repair
every 10 s) reads it back and, when it is not exactly as the agent makes
it, replaces it whole in one atomic transaction (delete and add again),
whatever it held: a table of that name with another chain priority, a set
of another type or a chain of someone else's is replaced too. A table as
it should be is not written. A table someone deleted is back within
10 s, meanwhile new tenant flows are tracked: `nft flush ruleset`
deletes it, as the nftables service's reload (`/etc/nftables.conf`
usually starts with it) does; firewalld's nftables backend replaces only
its own `firewalld` tables and leaves it alone. It
outlives the agent, which takes it over again when it starts. To remove
the agent from a host for good, delete it with the devices: `nft delete
table bridge ectobase-evpn`.

**What it does not do: filtering.** With `br_netfilter` on, the host's
filter chains still see tenant frames, untracked. A rule of the agent's
cannot override them: every table's chains run at a hook, an `accept`
ends only its own chain, and a drop anywhere is final. So a host
firewall that drops forwarded traffic drops tenant traffic: Docker's
`FORWARD` policy `DROP`, or a chain that accepts only `ct state
established,related` (untracked frames are neither; they are not
`invalid` either, so kube-proxy's `KUBE-FORWARD` drop of invalid
packets does not hit them). On such a host, accept the agent's ports
first, for example:

```
iptables -I FORWARD -m physdev --physdev-is-bridged --physdev-in ecto+ -j ACCEPT
iptables -I FORWARD -m physdev --physdev-is-bridged --physdev-in vx-+ -j ACCEPT
```

(with Docker, in its `DOCKER-USER` chain). In an nftables `inet` (or
`ip`) filter table, where `br_netfilter` gives the bridge as both
`iifname` and `oifname` of a bridged frame, name the agent's bridges
(a table cannot refer to the agent's set; `"br-*"` would also accept
Docker's `br-<id>` bridges):

```
nft insert rule inet filter forward iifname { "br-10000", "br-10001" } oifname { "br-10000", "br-10001" } accept
```

Or turn `br_netfilter`'s calls off where nothing on the host needs
them. Making tenant frames
skip `br_netfilter` altogether was rejected: it hands a frame to the IP
hooks whenever the global sysctl is on, and avoiding that would mean
replacing the bridges (tc forwarding), moving them into a namespace of
their own (cloud-hypervisor opens the taps in the host's), or VLAN
tagging tricks.

**A conntrack zone rule undoes it.** A rule that sets a conntrack zone
(`ct zone set`, iptables' `CT --zone`) on tenant frames, in a raw chain
after the agent's (any IPv4 or IPv6 `raw` priority), attaches a
conntrack template to the untracked packet: it is tracked, and NATed,
again. Keep such rules off the agent's bridges.

**nftables is required, br_netfilter or not.** `EnsureVNI` fails, and
with it every Attach on the VNI, when the table cannot be written (no
`nf_tables`, `nft_ct` or `nft_meta_bridge`). The agent does not skip
the table on a host without `br_netfilter`: Docker, kube-proxy or a CNI
may load it at any time later, and the tenant's traffic would then be
NATed without a sign. The three modules are in every distribution
kernel; the chart and the example unit load them.

**The underlay** is the host's own traffic: VXLAN (UDP 4789) between the
VTEPs is tracked and filtered as such. The host's firewall must let it
through, and no NAT rule may rewrite it.

## Configuration

### Fabric-wide

- **AS number.** `--asn` (default 65000) on the controller, the
  reflectors and the agents. It must be the same on all of them, and it
  may be any value in 1..2³²−1:
  - up to 65535, the route target is two-octet-AS-specific;
  - above 65535, it is four-octet-AS-specific (the 16-bit VNI still fits).
- **VNI range.** The controller's `--vni-range FIRST-LAST` (default
  10000–19999) must be within 1–65535. A type-1 route distinguisher
  carries the VNI in 16 bits.
- **Reflectors.** Set `--rr IP[:port]` on the controller and on every
  agent, once per reflector.
- **Originators.** Set the reflector's `--originator IP`, which is
  required, once per controller replica. Each one is that replica's
  `--bgp-local-address`.
  - After a start, a reflector sends nothing (End-of-RIB included) until
    every originator has sent its End-of-RIB, or until `--deferral-time`
    (default 30 s) runs out.
  - This keeps a restarted reflector from making a host believe the
    fabric is empty.

### Passwords (TCP-MD5) and GTSM

All of these are optional. Use both passwords or neither: the reflector
requires `--originator-password-file` once `--bgp-password-file` is set.
The binaries default to none; the Helm chart sets both by default
(generated, or `bgpPasswords.existingSecrets`; see [Deployment](#deployment)).

| Password | Reflectors' flag | Who also holds it | Rule |
|---|---|---|---|
| The clients' password | `--bgp-password-file` | every agent, in its own `--bgp-password-file` | — |
| The originators' password | `--originator-password-file` | every controller replica, in its own `--bgp-password-file` | Must differ from the clients'. No host ever gets it, so a host cannot pass for an originator. |

- **Password files.** Each file is one line of 1–80 bytes. Make it
  readable by root only. A file rather than a flag value keeps the
  password out of `ps`.
- **GTSM.** `--ttl-security-hops N` (0–254, 0 is off; 1 means directly
  connected) must be set on all speakers or none. A speaker without it
  gets no session from a reflector that has it.

### Timers

| Flag | Where | Default | Meaning |
|---|---|---|---|
| `--bgp-graceful-restart-time` | controller | 30 s | How long the reflectors keep a lost leader's routes. Range 1..4095. |
| `--bgp-hold-time` / `--bgp-keepalive` | controller | 9 s / 3 s | A dead controller host is noticed in 9 s. |
| `--hold-time` / `--keepalive` | reflector | GoBGP's 90 s; the example unit uses 9 s / 3 s | Set 9/3, so that a dead agent or controller is noticed in 9 s. |
| `--graceful-restart-time` | reflector, agent | 120 s | How long peers keep a dead reflector's routes. The agents and reflectors must agree. |
| `--deferral-time` | reflector | 30 s | The longest the reflector waits for its originators after a start. |
| `--resync-interval` | controller | 10 s | How often grants are committed again, the subjects looked at again (through the informer) and the routes synced. |
| `--collect-interval` | controller | 1 min | How often leases without grants are checked against their Machines, and the FabricSubjects of gone Machines deleted. |
| `--address-fence-duration` | controller | 3 h | The longest an address fence cuts off other Machines' attachments (see [Address fencing](#address-fencing)). |

The leader-election timings are controller-runtime's defaults, set
explicitly: lease 15 s, renew deadline 10 s, retry 2 s.

### Controller

- **`--bgp-local-address`** (required) is the source address of the
  backend's sessions. Every reflector lists it as an `--originator`.
- **`--router-id`** (required) is the speaker's BGP identifier.
- **`--fabric-mtu`** (default 1500) is the underlay's MTU. A Network's MTU
  is at most this minus 50.
- **`--fabric`** (default `default`) is the MachinePool label value.
- **`--namespace`** (default `ectobase-evpn-system`) holds the
  FabricSubjects, the `FabricEpoch` and the Lease.
- **`--provider-lease-namespace`** (default `ectobase-system`) holds the
  networkprovider's provider Lease, `network-plugin.evpn.ectobase.dev`. It
  must equal the core controller manager's `--provider-lease-namespace`,
  where central looks for it.
- **`--leader-elect`** (default true) should stay on.
- **`--runtime-endpoint`** is the in-process NetworkRuntime socket.
- **`--health-probe-bind-address`** (default `:8091`; `0` is off) serves
  `/healthz` and `/readyz`. A bare IPv6 address with a port (such as
  `$(HOST_IP):8091` on an IPv6 node) is split at the last colon.

### Agent

- **`--vtep-address`** (required, IPv4) is the host's underlay address.
  It is used as:
  - the VXLAN source;
  - the BGP identifier and session source;
  - the next hop of the host's routes;
  - the `node` of each attachment.

  It also has to match the address core reports for the host, for
  address fencing (below).

  An attachment keeps its node for its whole life, so the agent refuses
  to start with another `--vtep-address` while `node.json` has
  attachments. It may change only on an empty host.
- **`--tap-queues`** (default 1) is the queue pairs of every tap. Above 1,
  the taps are multi-queue. The ERI's Attach carries no queue count, so
  this one flag applies to every tap. It must match what
  cloud-hypervisor opens.
- **`--endpoint`** (default `unix:///run/ectobase/evpn-node.sock`) is the
  socket the computelet connects to.
- **`--fabric`** (default `default`) is the fabric the host is on: the
  attribute `evpn.ectobase.dev/fabric` the agent advertises, which network
  classes select by. Set it to the controller's `--fabric` (the pools'
  label). A plain string of at most 64 characters, without an `int:`,
  `bool:` or `version:` prefix.
- **`--state-dir`** (default `/var/lib/ectobase-evpn`) holds `node.json`.
- **`--sysctl-dir`** (default `/proc/sys/net`) is where the agent sets
  its devices' sysctls. In a container, mount the host's `/proc/sys/net`
  elsewhere and point this there (the chart: `/host/proc/sys/net`).

### Address fencing

A Fence for a lost host carries core's Host addresses (`host_addresses`).
These come from the computelet's `--storage-address`. The backend records an
address fence of each address in the fenced Machine's FabricSubject
(`spec.addressFences`: the node, the fenced epoch, the time of its first
Fence). While one stands for a node, every attachment on that node, of
every Machine, not only the fenced one, is cut off: its routes are not
originated.

**A Commit on a cut-off node is accepted and held.** It is stored, and
core shows the grant `Ready` and committed (`status.committedEpoch`), but
its route goes out only when the node's last address fence ends, at once
and without core's help. The alternatives were rejected: `FENCED` would
hold the grant as `Superseded` for good, and `Unavailable` would leave
the comeback to core's backoff (up to about 16 min). So a grant that core
shows committed may be unrouted while its host is fenced: check the
FabricSubjects' `spec.addressFences` (an entry without `ended`) for the
host's VTEP.

**Held after a switch-over.** Only a fenced Machine's own next epoch on
the host ends its address fences. A live migration's target, or a new
Machine, of a subject that was not fenced, placed on a cut-off host that
core does not quarantine, is accepted and held like any other attachment
there: after the switch-over it stays unrouted until the fence ends.
This can happen after a `PoolLost` (its hosts get no `LostAt`, so no
quarantine) or for a `HostLost` host between the end of core's
quarantine (3 h from `LostAt`) and the end of the fence (3 h from the
later Fence). A grant condition that shows the held state (rather than a
plain `Ready`) is a possible follow-up.

A host loss costs one write per Fence, whatever the number of attachments
on the host, and a repeated Fence writes nothing and keeps the fence's
start time.

**The computelet's `--storage-address` must therefore list the host's
`--vtep-address`.** Give it once per address, the storage network's and
the VTEP, for example
`--storage-address=10.0.1.11 --storage-address=192.0.2.11`, or use one
address for both. Otherwise a Fence's addresses match no node, and only
the fenced epochs' own routes go: the lost host's other machines stay
announced until their own Fences arrive. The backend notices this on
every Fence with host addresses: when a fenced attachment's VTEP is none
of them, it logs a warning naming the VTEP and the addresses (`an address
fence does not include the VTEP of a fenced attachment`). The ERI's
FenceResponse has no field to carry it, so it shows only in the
controller's log.

**An address fence is bounded.** It ends:

- **when the host proves alive:** a fenced Machine's next epoch (above its
  fenced epoch) is committed on the fenced node. Its binding came from
  that host's computelet after the Fence, so the host runs, and **every**
  address fence of that node ends at once (log: `a host cut off by an
  address fence is alive`). This is what happens after a `PoolLost`,
  whose hosts are not quarantined and whose Machines recover back onto
  them, and after a `HostLost` whose host returns before
  `--address-fence-duration`; or
- once that Machine was unfenced **and** has a live attachment above the
  fenced epoch elsewhere: it recovered to another host and core let its
  Fence go. Whichever comes last, the Unfence or the next epoch's Commit,
  ends that Machine's fence; or
- `--address-fence-duration` (default 3 h, as long as provider-ceph's
  blocklist entries) after its first Fence.

An ended fence is kept (marked `ended`), so the same Fence repeated, by a
retry or by core's re-fencing, cuts nothing off again; a Fence of a later
epoch starts a new one. It goes with its FabricSubject.

**Trust.** The host-alive rule trusts the binding's node: a compromised
computelet that writes a forged node into a fenced Machine's new-epoch
binding can end the address fence of another host (see
[What a compromised host can and cannot do](#what-a-compromised-host-can-and-cannot-do)).

The node is cut off while any Machine's address fence of it stands. An
Unfence without a recovery ends nothing: core also unfences when a Fence
goes because its Machine was deleted, and then the host is no less lost,
so that Machine's address fence lasts the full duration. The fenced
Machine's own fenced epochs stay fenced for good. Its FabricSubject is
kept until its address fences end.

**Machines core does not fence.** A Machine on the lost host whose
recovery policy is `Manual`, or one whose Fence is still to come, gets no
Fence of its own, but the address fence of another Machine of that host
cuts it off all the same: its guest is unreachable over the fabric while
the fence stands. A `Wait` Machine is fenced, and core holds its Fence
until an operator acts: its address fence holds every other Machine of
the host too, up to `--address-fence-duration`. When the host was not
really lost (a partition that healed), an operator brings such a Machine
back by:

- recovering a fenced Machine of the host back onto it (its next epoch
  there ends the host's address fences), or recovering such a Machine
  elsewhere: its next epoch is a new attachment on another host; or
- recovering the fenced Machines elsewhere and letting their Fences go;
  or
- waiting for `--address-fence-duration`.

Meanwhile its grant stays `Ready` and committed, held unrouted.

## RBAC

`deploy/rbac/ectobase-evpn-controller.yaml` is the controller's complete
set of permissions. It is the chart's `templates/controller-rbac.yaml`
rendered for the release `ectobase-evpn` in `ectobase-evpn-system` (`make
rbac`; `make test-chart` fails when it is stale): edit the template.
`cmd/ectobase-evpn-controller`'s run test and the end-to-end test run the
controller with exactly these permissions, through impersonation.

- **ServiceAccount:** `ectobase-evpn-controller` in `ectobase-providers`
  (the chart's `controller.namespace`), the plugin's registered provider
  identity (see [Steps](#steps)). Rename it throughout if your identity
  differs, and `ectobase-evpn-system` if your `--namespace` does.
- **ClusterRole:**
  - `networks` and `networks/status`;
  - `networkleases`, `networkaddressclaims` and `networkvniclaims`;
  - core's networkprovider set: `networkattachments` and their status,
    `fences` and their status, `machines` (get, and list: the backend
    deletes the FabricSubjects of gone Machines, and a lease stays while
    its Machine wants it), `networkplugins` (get: the plugin's UID), and
    `hostproviderstatuses` (read) with their status (patch), for core's
    host reporter, which writes nothing while the backend has no
    `AssessHosts`;
  - events.
- **Role in `--namespace`:**
  - `fabricsubjects` (read through an informer: list and watch; deleted
    once their Machine is gone);
  - `fabricepochs`;
  - `coordination.k8s.io` `leases`.
- **Role in `--provider-lease-namespace`** (`ectobase-system`): `leases`
  (get, create, update, patch), for the provider Lease. Rename the
  namespace if the core controller manager's `--provider-lease-namespace`
  differs.

**Tenants.** Tenants may create, read and delete `Network`s. They may be
allowed to read `NetworkLease`s, which show their interfaces' addresses.

They must not be allowed to create, update or delete any of the
following:

| Resource | What a tenant could do with write access |
|---|---|
| `networks/status` | Set a Network's VNI or MTU: put its interfaces on another Network's VNI. |
| `networkleases`, `networkaddressclaims` | Take or free another interface's address. |
| `networkvniclaims` | Take or free a VNI. |
| `fabricsubjects` | Change the backend's state, and with it what the fabric announces. |
| `fabricepochs` | Move the leader token. |

Do not grant these through broad wildcards (`evpn.ectobase.dev/*`) in
tenant roles.

## Trust model and security

### BGP: who may peer, and what it may send

- **Who may connect.** A reflector accepts sessions only from:
  - its `--clients` prefixes (the hosts, as route-reflector clients);
  - its `--originator` addresses (the controller replicas, as static
    passive peers).

  The passwords and GTSM narrow this further. Without them, anyone who
  can reach the reflector from a client prefix gets a session.
- **Import policy.** The reflector **rejects every route a client
  sends**. It reflects only the originators' routes. The agent's speaker
  is receive-only: its export policy rejects everything, as defence in
  depth. The controller's speaker is originate-only: it imports nothing,
  so GoBGP's MAC Mobility check never compares its routes with a previous
  leader's.
- **What a client sees.** A client receives every route of the fabric:
  all tenants' MACs, IPs and VTEPs. It cannot inject any route.
- **Controller replicas are trusted.** Only the leader originates. A
  deposed leader's writes are refused by its token (see
  [Leader election](#leader-election)), and its stale routes last at most
  the graceful-restart time after its sessions drop.

### What a compromised host can and cannot do

**It can** do everything its own kernel can:

- send VXLAN frames into any VNI, towards MACs it knows (there are no
  underlay ACLs yet);
- answer for, or drop, the traffic of the attachments it hosts;
- read every route;
- report bindings (node, mac) for its own grants, which the backend
  originates. One limit applies: two subjects never share a MAC on one
  VNI (that Commit is CONFLICT).
- through a compromised computelet, which reports the bindings: write a
  forged node into a fenced Machine's new-epoch binding, and so end the
  address fence of another (lost) host (see
  [Address fencing](#address-fencing)). The binding's node is not checked
  against the host that reported it.

**It cannot:**

- announce routes, for itself or for other hosts;
- learn the originators' password;
- move another host's MAC (the other hosts have learning off, and their
  entries are static and sticky);
- stay on the fabric after a Fence with its address: its routes go, and
  the other hosts drop their entries towards it. It is also never sent
  unknown unicast, because the VXLAN ports do not flood it.

### Guest isolation

**The guard.** Each tap has a classic-BPF filter on its tc ingress
(cls_bpf with a gact drop). It passes only the guest's own frames:

- from the guest's MAC only;
- IPv4 only from the guest's leased address;
- ARP only with the guest's MAC and address as sender (or `0.0.0.0`, for
  a probe).

It drops:

- UDP from port 67, and UDP to port 68 (the guest cannot serve or forge
  DHCP);
- UDP to port 67, frames to the DHCP server's MAC, and ARP for its
  address. The agent's DHCP server reads these first, so they never
  reach the fabric.
- every other ethertype, IPv6 included;
- VLAN-tagged frames.

Learning is off on every bridge port. The guest's MAC is a static, sticky
entry on its tap, and every remote MAC a static, sticky entry on
`vx-<vni>`, so a guest cannot take another guest's traffic.

**Host isolation.** No agent device takes part in the host's IP stack:

- IPv6 is disabled on `br-*`, `vx-*` and the taps (no link-local
  addresses, ND, MLD or RS);
- each bridge has `arp_ignore` 8, `rp_filter` 1,
  `drop_unicast_in_l2_multicast` 1 and multicast snooping off;
- a drop-all filter on the bridge's tc ingress drops whatever the bridge
  would deliver to the host, whatever the host's global sysctls are.
  Forwarded frames never pass that hook.

A guest cannot ARP, ping or connect to any host address, and no host
frame enters a tenant's L2.

**Guests are IPv4 only, and use their DHCP address only.**

- IPv6 is not filtered by address but dropped altogether.
- A statically configured address other than the lease is dropped.
- VLANs inside the guest do not work.

**Re-applied.** The agent re-applies every tap's guard, every VNI's
isolation sysctls and qdiscs, its nftables table, and the FDB every
10 s. A manual `tc`, `nft` or `sysctl` change on these devices lasts at
most that long.

**Not covered:**

- **Broadcast and multicast floods.** A guest's broadcast and multicast
  frames reach every guest of its VNI on every host, and nothing limits
  their rate. The DHCP servers' replies are the exception: a burst of
  10, then 2 per second per tap. A guest's DHCP DISCOVER floods the
  fabric too, and only the agent owning the MAC answers.
- **Unicast to the guest's own Network.** A guest can still send to any
  MAC and address of its Network.
- **ARP target fields.** The guard checks the sender fields of a guest's
  ARP but not the target fields.
- **A zombie host's local guests.** The guard runs in the host's own
  kernel. A compromised host is not bound by it.
- **A lost but still running host** can keep sending VXLAN frames to MACs
  it knows until underlay ACLs exist. Its own local guests keep reaching
  each other on its bridges, since a Fence acts on the fabric, not on the
  lost host.
- **No host firewall rule** (`nft` input drop on `br-*`) is installed,
  because the bridge's tc drop covers that. It was not verified rootless.
  The agent's nftables table only marks tenant frames untracked (see
  [br_netfilter, kube-proxy and host firewalls](#br_netfilter-kube-proxy-and-host-firewalls)).
- **The host's filter rules** still see tenant frames where
  `br_netfilter` calls iptables, and one that drops forwarded traffic
  drops them (same section).

## IPAM: leases and their lifetime

- **One lease per interface and Network.** Each Machine interface on a
  Network has a `NetworkLease` named
  `<machine UID>.<interface>.<network>` (a lease made before this release
  keeps its name `<machine UID>.<interface>` and is still found for its
  Network), with its MAC, its IP and its Machine's name. Every epoch's grant of the interface (a live
  migration's target, a recovery's or an offline migration's next epoch)
  is added to it, so the guest keeps its MAC and IP.
- **The lease outlives its grants while its Machine wants it.** Core
  prunes a recovered Machine's old grant (a Fence covers it) before it
  prepares the next epoch's. The last grant's Release therefore keeps the
  lease, without grants, while the Machine exists with that UID, is not
  being deleted, and still has the interface on this Network (read
  uncached). Otherwise it goes, with its address claims.
- **Collection.** The Network controller (on the leader) drops the leases
  without grants whose Machine no longer wants them: whenever the
  Network or one of its leases changes, and every `--collect-interval`
  (default 1 min) while it has such a lease. A deleted Machine's address
  is free again within about that interval.
- **An interface moved to another Network**, by any means, a live
  migration included: its grant on the new Network gets a lease there at
  once, while the old Network's grant keeps its own. The old lease goes
  once its last grant is released and the Machine no longer has the
  interface on that Network (or with the next collection). A lease of an
  earlier Network of the same name (deleted and created again) goes once
  no grant holds it; until then the new grant is retried.
- **MAC conflicts.** A Commit whose MAC another interface's live
  attachment already has on the VNI (a Machine that requested its own
  MAC) is refused as `CONFLICT` with a message starting `MACInUse:`. Core
  shows it on the grant as `Ready=False/BindingConflict` with that
  message, and retries it every resync interval.
- **The backend's subjects.** The backend keeps one `FabricSubject` per
  interface. It deletes the subjects whose Machine is gone (listed live,
  every `--collect-interval`) and whose attachments are all withdrawn; a
  Machine UID is never used again. Its verbs cost the same whatever the
  number of interfaces: it keeps its routes indexed per key, and checks
  and updates only a verb's own routes at its speaker. With 4,000
  interfaces (in memory, `pkg/fabric`'s `TestResyncScales`), a Commit of
  every one again, as the networkprovider does each resync interval, takes
  about 20 ms, and the backend's own resync as long.

## Leader election

The controller's manager elects one leader with the Lease
`ectobase-evpn-controller.evpn.ectobase.dev` in `--namespace`. Only the
leader runs, in this order:

1. the speaker;
2. the backend;
3. core's networkprovider (with its own leader election disabled, so it
   never talks to a backend whose speaker is down).

The Network controller runs on the leader too (controller-runtime's
leader election covers it). Followers only stand by: no controller, no
speaker.

**The token and Deposed.**

- **Drawing a token.** A new leader draws a token from the `FabricEpoch`
  named `leader` in `--namespace`. It raises the epoch by one, and past
  every token any FabricSubject carries, logging `leaderToken`.
- **Stamping.** Before its speaker connects and before it serves, the
  leader stamps the token on every FabricSubject. The CRD refuses any
  write with a lower token, so from then on the old leader's writes are
  refused.
- **Re-claiming.** Every `--resync-interval` the leader looks at every
  subject again through an informer of the FabricSubjects (list and
  watch). A subject the informer shows as the leader wrote it costs
  nothing; any other (changed by another writer, created by an old leader
  after the handover, or not yet in the informer) is read live, stamped
  and adopted. A subject that cannot be decoded is skipped and logged
  (`skipping a subject that cannot be decoded`): it keeps what the leader
  had of it, its verbs are `Unavailable`, and every other subject is
  served.
- **Deposed.** A replica whose write a newer token refused logs reason
  `Deposed`, abandons its speaker and exits non-zero. systemd or
  Kubernetes restarts it as a follower.
- **Deleting is harmless.** Deleting the Lease or the `FabricEpoch` does
  no harm: the next leader re-creates the counter above every stored
  token. The CRD refuses lowering it in place. Restoring an old copy is
  harmless too, for the same reason.

**The liveness rule (two clocks).** Before every verb and every resync,
and once a second in the leader's loop, the controller checks that it
still leads. It leads only while its last successful Lease renewal as
holder **began less than the renew deadline (10 s) ago, on both** of its
clocks:

- the **monotonic clock**, which no one can set;
- the **wall clock**, which runs on through a suspend that the monotonic
  clock does not see. A suspended or snapshotted VM therefore refuses at
  once on waking.

Another candidate can take the Lease only 15 s after it observed this
leader's last renewal, so the two leaders never overlap, without needing
synchronised clocks. A failed check cancels the leader's part: the
speaker is abandoned without a NOTIFICATION, and the process exits.

**Residual windows:**

- **Stale routes after a leader loss.** The reflectors keep a lost
  leader's routes for the graceful-restart time, **at most 30 s** after
  its sessions drop. The sessions drop:
  - at once when the process exits or loses the Lease;
  - after the 9 s hold time when its host dies, so **at most 39 s** in
    all.

  The new leader originates the very same NLRIs (the RD is the VTEP's,
  not the backend's), so in the common case nothing changes for the
  hosts.
- **A Fence during the handover.** A Fence the new leader serves
  withdraws its own routes at once. The stale copy the old leader
  announced (from another address) stays at the reflectors until those
  30 s end.
- **A hypervisor pause that stops both clocks** (until NTP steps the wall
  clock). On waking, the process believes it leads for **less than 10 s**.
  - Its writes in that window are refused once the new leader has
    stamped the subjects.
  - Its speaker can reconnect and re-advertise the routes it held for up
    to the 1 s check, and the reflectors then keep them for the
    graceful-restart time.
- **A check-then-act write** that lands after the handover is either seen
  by the new leader's stamp (which conflicts and re-reads it) or refused.
- **The reflectors' deferral wait.** After a reflector restart, it waits
  for every listed originator. Followers run no speaker and never send an
  End-of-RIB, so with more than one replica a restarted reflector waits
  the full `--deferral-time` (30 s) before it sends anything.
  - Meanwhile its clients are unsynced: forwarding continues as
    programmed, and only updates wait.
  - With two reflectors, restart them one at a time: the agents stay
    synced through the other.
  - An empty speaker on the followers was rejected: its End-of-RIB would
    purge the old leader's stale routes before the new leader originated
    them.

## Failure behaviour

- **A reflector outage.** The hosts' kernel FDB stays as programmed, and
  forwarding continues.
  - An agent programs only while synced: a session is established and its
    End-of-RIB has arrived. Changes therefore wait until a reflector is
    back.
  - With two reflectors, one is enough.
  - A reflector exits without a NOTIFICATION, so its peers keep its routes
    for its graceful-restart time.
  - A restarted reflector sends its End-of-RIB only after its originators
    have sent their routes.
- **A backend (controller) restart or leader change: no blackhole.**
  1. The new leader rebuilds every route from the FabricSubjects.
  2. It syncs them into its speaker.
  3. Only then does it connect to the reflectors.

  Its End-of-RIB, which ends the reflectors' graceful-restart wait, comes
  with all its routes, and the reflectors keep the old leader's routes
  until then. The end-to-end test's reflector restart answered 100 of 100
  pings.
- **A lost host: the address fence.** Core's lifecycle controller issues
  a Fence with reason `HostLost` and the host's addresses. The backend:
  - withdraws the fenced epochs' routes for good (an Unfence lets new
    holders in, never the fenced ones back);
  - marks every attachment whose node is one of the addresses as
    cut off, of every Machine: it is not originated (a Commit there is
    accepted and held), until a fenced Machine's next epoch is committed
    on the host (it lives), every Machine whose Fence carried the address
    recovered elsewhere and was unfenced, or `--address-fence-duration`
    (see [Address fencing](#address-fencing)).

  The other hosts drop their entries towards the lost host within moments
  (275 ms in the end-to-end test, which keeps a Machine on the lost host
  that only the address fence cuts off; when the fenced Machine recovered
  back onto that host, it was back 2.5 s later, its Fence still
  standing). A host that comes back serves new grants at once: they are
  held until its address fences end, and the first fenced Machine that
  recovers there ends them.
- **The stale-route filter.** A reflector that dies without a
  NOTIFICATION leaves its routes at the hosts as stale. While another
  session keeps the agent synced, the agent ignores stale paths, so a
  route the backend withdrew (for example a Fence) does not keep its FDB
  entry through a dead reflector's stale copy.
- **An agent restart.** The kernel's taps, bridges and FDB stay, and
  running VMs keep their connectivity. The agent:
  - re-adopts its devices from `node.json`;
  - restarts the DHCP servers;
  - sweeps marked devices of no attachment, but for a tap a VM still has
    open (a queue attached): that one stays, with its VNI's devices, and
    is logged as an error (`a tap of no attachment is in use by a VM`).
    Its guest is one the host no longer knows (a lost or replaced
    `node.json`): stop that VM, or attach its interface again;
  - reprograms the FDB once it is synced.

  An attachment it cannot plumb is logged and retried every 10 s, and it
  stops nothing else. One VNI that fails does not stop the others.
  The end-to-end test restarts hostA's agent while a guest there is
  pinged: 100 of 100 pings were answered, and every tap kept its ifindex
  and its guard filters.
- **DHCP.**
  - The lease is fixed at 24 h. It offers the leased address, the
    prefix, the MTU and the server identifier, but no router and no DNS.
  - The server identifier is the network's first address, with the MAC
    `0a:ec:00:<VNI, 24 bits>`. That MAC is the same on every host, so a
    migrated guest's ARP entry stays right.
  - Each host answers the guest's ARP for the identifier, so a unicast
    RENEW to the first address is answered by the guest's current host,
    and a REBIND by broadcast too.
  - A DHCP server that dies is started again within 10 s.
- **The guards** are re-applied every 10 s, together with the bridge
  isolation. A removed qdisc, filter or sysctl comes back.
- **Live migration.**
  - The target is announced at LOCAL_PREF 50 next to the source.
  - After the switch-over it is promoted (LOCAL_PREF 100, a higher
    epoch) and the source's route is withdrawn.
  - The source host's guests follow the promoted route at once, even
    while the source attachment still exists.
  - MAC and IP are kept. The end-to-end test answered 148–150 of 150
    pings across a migration.

### Network conditions

| Condition | Status | Reason | Meaning |
|---|---|---|---|
| `Ready` | True | `Allocated` | The Network has its VNI (`status.vni`, set once) and MTU (`status.mtu`). Grants are prepared only for a Ready Network. |
| `Ready` | False | `VNIRangeExhausted` | No VNI of `--vni-range` is free. Retried every 30 s. VNI claims whose Network is gone are reaped first. |
| `Ready` | False | `VNIConflict` | The Network's `status.vni` is claimed by another Network. This can happen after a claim was deleted by hand and then taken. |
| `MTUCapped` | True | `FabricMTU` | `spec.mtu` is above `--fabric-mtu − 50`, so the interfaces get the cap. The condition is absent when the MTU is not capped. |

The CRD also enforces these rules:

- a Network's name has at most 63 characters (it becomes a label value);
- `spec.cidr` is an IPv4 network address of /16–/30 and immutable;
- `spec.mtu` is 576–9000, and immutable (set, changed or removed: all are
  refused). The grants' contexts carry it.
- a Network with leases cannot go: its finalizer
  `evpn.ectobase.dev/network` holds it until the last lease is gone,
  then deletes its claims. A lease stays while its Machine has the
  interface on the Network (see [IPAM](#ipam-leases-and-their-lifetime)),
  so deleting a Network that Machines still use leaves it `Terminating`
  until the last of them is deleted or drops the interface. Meanwhile
  Prepare takes no new interface on it, but takes the new grants of the
  interfaces leased on it already: its Machines can still be recovered
  and migrated.

## Known gaps

**Out of scope (later slices):**

- No L3: no gateway, routing between Networks, egress or NAT.
- No IPv6, DHCPv6 or DNS.
- No security groups.
- No ToR / EVPN interop: only the hosts are VTEPs.
- Only tap devices: no vhost-user, VF or vDPA.
- No underlay ACLs.

**Known gaps of the implementation:**

- **Tombstones grow.** The agent's `node.json` keeps a tombstone per
  detached attachment, and a FabricSubject keeps its released attachments
  while its Machine exists. Both grow with churn; a Machine's
  FabricSubjects go once it is deleted.
- **A lost host can still send** VXLAN frames to MACs it knows (no
  underlay ACLs). See also the guard's
  [not covered](#guest-isolation) list.
- **A stale route during a handover.** A Fence the new leader serves
  leaves the old leader's stale copy at the reflectors for up to 30 s
  (see [Leader election](#leader-election)).
- **One queue count.** A tap's queue count is the agent's
  `--tap-queues`, not per interface.
- **Requested MACs are not checked.** A host can bind any MAC for its own
  grants (a requested MAC wins over the lease's), provided no other
  subject has it on that VNI.
- **An address fence also cuts off Machines core did not fence** on the
  lost host, for as long as it lasts (see
  [Address fencing](#address-fencing)).
- **A fixed VTEP.** `--vtep-address` may change only on a host without
  attachments.
- **Old devices.** Devices made before the ifalias mark existed are not
  swept.
- **Slow updates after a reflector restart.** With follower replicas, a
  restarted reflector withholds updates for up to `--deferral-time`
  (forwarding is unaffected).
- **No DaemonSet or Deployment manifests yet.** See
  [Deployment](#deployment).
