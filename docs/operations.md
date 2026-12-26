# Operating the evpn provider

This document covers deployment, host requirements, configuration, cells,
RBAC, the trust model, leader election, failure behaviour and the known gaps.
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
  in `ectobase-providers`) and the Job that registers it (see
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
  also in `ectobase-providers`, where the chart puts its own copy of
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
  - The plugin directory of core's computelet: a `hostPath` for
    `/run/ectobase/plugins`, where `--endpoint` is. The computelet finds
    every plugin's socket there (its `--plugin-dir`); nothing names the
    agent to it.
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

**Decide before the first VM where the fabric's records live.** The records (the
FabricSubjects, the `FabricEpoch` and the leader-election Lease) say who holds which
address, and they cannot be moved later. There are two places:

- **The Kubernetes cluster under central**, the default. While its kube-apiserver is away,
  no cell recovers a Machine with an evpn interface. Central's ectobase apiserver may be
  away: the cells do not need it.
- **An API server of the fabric's own** (`--state-kubeconfig`; in the chart
  `controller.state.kubeconfigSecret`). The cells then recover while the Kubernetes cluster
  under central is away too, and you run and back up one more API server.

[Cells](#cells) has what the second one needs.

1. **CRDs.** Apply `config/crd/bases` to central's kube-apiserver. There
   are six:
   - `networks`
   - `networkleases`
   - `networkaddressclaims`
   - `networkvniclaims`
   - `fabricsubjects`
   - `fabricepochs`
2. **RBAC and the provider identity.** Install core's central chart first:
   it makes the namespace `ectobase-providers` and the ClusterRole
   `ectobase-network-provider`, which this provider's identity is bound to.
   The identity is the controller's ServiceAccount, `<release>-controller`
   in `ectobase-providers`, named by name and UID on the NetworkPlugin
   `evpn.ectobase.dev` (`spec.identityRef`). Central admits the
   controller's Fence entries, the plugin's status and its reports on hosts
   only from that identity (core's `docs/deployment.md`, *Provider
   identities*), and kube-apiserver must forward the user's UID to central.

   - **With the chart** there is nothing to do: after every install and
     upgrade its Job `<release>-register` runs the controller's image with
     `--register`, which creates the NetworkPlugin, or updates its
     `identityRef` when the ServiceAccount was made anew. Install the
     release in any namespace but `ectobase-providers`: central lets no
     identity of that one register a provider.
   - **Without it**, apply `deploy/rbac/ectobase-evpn-controller.yaml`
     (rendered from the chart by `make rbac`), adjusted to the
     controller's namespace (see [RBAC](#rbac)), then register as an
     operator: `ectobase-evpn-controller
     --register=ectobase-evpn-controller --kubeconfig=<central>`. Repeat
     it whenever the ServiceAccount was recreated.

   The NetworkPlugin is no resource of the release, and nothing here
   deletes it: every grant names its UID, so it must stay the same object
   through upgrades and reinstalls. After an uninstall for good, delete it
   by hand once no NetworkAttachment names it.
3. **Reflectors.** Production needs two, on two nodes: then one can restart or
   fail, and no VM loses a connection. With one, its failure together with the
   controller's is an outage (see [Known gaps](#known-gaps)). The chart's default
   is one: set `rr.replicas: 2`, an `rr.nodeSelector` that matches the two nodes,
   and both addresses in `controller.flags.rr` and `node.flags.rr`.
   - `--router-id`: an IPv4 address; it is also the cluster id.
   - `--clients`: the prefixes the hosts connect from.
   - `--originator`: one per controller replica, each replica's
     `--bgp-local-address`.
   - Optionally the passwords and GTSM (see [Configuration](#configuration)).
4. **Controller.** Make its certificate for the cells first (see [Cells](#cells)): it
   does not start without. With the chart, that is `certManager.enabled`, or a Secret
   `<release>-controller-cells` in `ectobase-providers` that you fill; the install fails
   and names what is missing. To look, whoever installs or upgrades the chart must be
   allowed to `get` the Namespace `kube-system`, that Secret (with `certManager.enabled`
   the Issuer `ectobase-provider-ca` in `ectobase-providers` instead) and, unless
   `bgpPasswords` names Secrets of yours or is `insecure`, the Secrets
   `<release>-bgp-clients` and `<release>-bgp-originators` in the release's namespace;
   otherwise helm ends with `forbidden`. Set:
   - `--router-id` and `--bgp-local-address`;
   - `--rr`, once per reflector;
   - `--vni-range`, `--fabric` and `--fabric-mtu`;
   - `--namespace` (default `ectobase-evpn-system`);
   - `--cell-certificate-dir`, `--known-cells` and `--known-cells-configmap` (the
     chart sets them);
   - `--state-kubeconfig`, if the records do not go into the Kubernetes cluster under
     central;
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
   - keep `--endpoint` in the computelet's plugin directory,
     `/run/ectobase/plugins`: core's computelet finds it there. No other
     socket belongs in that directory (the controller's
     `--runtime-endpoint` is elsewhere);
   - make the computelet's `--storage-address` include the
     `--vtep-address` (see [Fencing a lost host](#fencing-a-lost-host)):
     the backend refuses the host's interfaces otherwise. By default the
     computelet reports every global unicast address of the host, which
     includes it;
   - keep the host's DHCP client and network manager away from `ecto*`,
     `br-*` and `vx-*` (for dhcpcd, use `denyinterfaces`).
6. **Cells.** Label the ComputeCells whose hosts run the agent
   `evpn.ectobase.dev/fabric=<--fabric>`: the controller's hooks keep
   `evpn.ectobase.dev` grants on those cells.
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

   The class needs nothing said about fencing: central requires of a
   class's plugin, by default, that its Fence cuts off a lost host, and evpn
   declares that it does. The backend's Identity has the capability
   `eri.ectobase.dev/subject-fencing`, and the NetworkPlugin's
   `status.capabilities` shows `subject-fencing` (see
   [Fencing a lost host](#fencing-a-lost-host) for what it covers).

   Every agent advertises the plugin `evpn.ectobase.dev` through its
   Identity, with the attribute `evpn.ectobase.dev/fabric=<its --fabric>`
   and the device kind `DEVICE_KIND_TAP`. A host may serve evpn beside
   other network plugins, each on its own socket, and a Machine may have
   interfaces of several classes.

### Upgrades

Upgrade in this order:

1. **CRDs** (`config/crd/bases`), first: newer controllers write fields
   older CRDs would prune (a lease's `spec.machine`). With `--state-kubeconfig`, in both
   API servers.
2. **RBAC** (`deploy/rbac`), with the CRDs: a newer controller may need
   more.
3. **Reflectors, one at a time**, and before the controllers: the leader
   answers every Fence `Unavailable` while a reflector without ADD-PATH is
   connected to it. Wait until the restarted one has its sessions back (its
   clients are synced through the other meanwhile; with followers it may
   withhold updates for `--deferral-time`, and Fences wait as long).
4. **Controllers.** Replace the replicas one at a time. Every new leader
   draws a higher token and stamps every FabricSubject before it serves,
   so an old leader still running cannot write after it; the reflectors
   keep the old leader's routes for its graceful-restart time meanwhile.
   Before the first controller that declares `subject-fencing`, upgrade every
   agent to one with the [source check](#who-may-send): a host without it goes
   on taking a fenced holder's frames. Core has to know the capability too, or
   it reports every host not ready. That controller has no
   `--address-fence-duration`: remove the flag. The address fences a
   FabricSubject has are dropped, and what they held back is routed again.
5. **Agents, host by host.** An agent restart keeps running guests
   connected: it re-adopts the taps, guards and bridges from `node.json`
   (and its nftables table with them) and reprograms the FDB once
   synced (the end-to-end test's `AgentRestart` stage). Keep the same
   `--vtep-address`, `--state-dir` and `--tap-queues`. Devices of an agent
   without the [source check](#who-may-send) get it in place, after the
   first FDB write from a synced fabric: no frame of a routed sender is
   lost, and until then the host checks no sources. An older agent put back
   makes the devices again, and its guests are off the fabric until it has
   written the FDB.

**Changing `--vni-range`.** A Network keeps the VNI it has
(`status.vni`, set once), inside the range or not. New Networks get VNIs
from the new range only; a VNI is never shared, whatever the ranges,
since its claim (`NetworkVNIClaim`) is cluster-wide. A Network outside a
narrowed range keeps its VNI and its claim until it is deleted, and the
reaping of leaked claims (when the range is exhausted) looks only at the
range. Widening the range ends `VNIRangeExhausted` at the next retry
(30 s).

## Host requirements

- **Linux 5.18 or later**, for locked bridge ports (see
  [Who may send](#who-may-send)). On an older kernel every Attach of a new
  VNI fails with a message that says so. Use a kernel that also drops VXLAN
  frames with an invalid source MAC (6.9, or 6.1.90, 6.6.30 and 6.8.9 of the
  stable series): without that a compromised host can make another host
  learn the broadcast address, and so draw a VNI's broadcasts to itself.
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
  - `br-<vni>` and `vx-<vni>`, one each per VNI in use on the host, for one
    Network at a time (see [One Network per bridge](#one-network-per-bridge));
  - `ecto<11 hex>`, one per attachment.

  The agent marks every device with the ifalias `ectobase-evpn`, on a bridge
  followed by the UID of its Network. It lists, sweeps and deletes only
  marked devices of canonical names. Devices of other software that happen
  to match the names are left alone.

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
  10000–65535) must be within 1–65535. A type-1 route distinguisher
  carries the VNI in 16 bits, so VXLAN's 16 million are not to be had.
  - Give the fabric as many VNIs as you can. A large range costs nothing.
    Leave out those that something else on the underlay uses.
  - The VNI of a deleted Network is free at once. The search for a new
    Network's VNI starts at a place drawn from the Network's UID, so the
    next Network hardly ever gets the VNI freed last: about once in as many
    Networks as the range has VNIs, more often the fuller the range is.
    Nothing forbids it. A host that still has an interface of the deleted
    Network then keeps the new one's waiting (see
    [One Network per bridge](#one-network-per-bridge)).
  - In a small range VNIs come back soon: with 10 VNIs, the next Network
    gets the one freed last at least one time in ten, and always if no
    other is free.
- **Reflectors.** Set `--rr IP[:port]` on the controller and on every
  agent, once per reflector.
- **Originators.** Set the reflector's `--originator IP`, which is
  required, once per controller replica. Each one is that replica's
  `--bgp-local-address`.
  - After a start, a reflector sends nothing (End-of-RIB included) until
    every originator has sent its End-of-RIB, or until `--deferral-time`
    (default 30 s) runs out.
  - This keeps a restarted reflector from making a host believe the
    fabric is empty, for as long as it waits.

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
| `--bgp-graceful-restart-time` | controller | 30 s | How long the reflectors keep a lost leader's routes, and so how long a Fence can wait after a leader change. Range 1..4095. |
| `--bgp-hold-time` / `--bgp-keepalive` | controller | 9 s / 3 s | A dead controller host is noticed in 9 s. |
| `--hold-time` / `--keepalive` | reflector | GoBGP's 90 s; the example unit uses 9 s / 3 s | Set 9/3, so that a dead agent or controller is noticed in 9 s. |
| `--graceful-restart-time` | reflector, agent | 120 s | How long peers keep a dead reflector's routes. The agents and reflectors must agree. |
| `--deferral-time` | reflector | 30 s | The longest the reflector waits for its originators after a start. |
| `--resync-interval` | controller | 10 s | How often grants are committed again, the subjects looked at again (through the informer) and the routes synced. The hosts are assessed at least every 10 s too. |
| `--cell-api-qps` / `--cell-api-burst` | controller | 50 / 100 | Requests a second to the API of each cell, and how many at once. Every cell has a budget of its own. |
| `--collect-interval` | controller | 1 min | How often leases without grants are checked against their Machines, and the FabricSubjects of gone Machines deleted. |

The leader-election timings are controller-runtime's defaults, set
explicitly: lease 15 s, renew deadline 10 s, retry 2 s.

### Controller

- **`--bgp-local-address`** (required) is the source address of the
  backend's sessions. Every reflector lists it as an `--originator`.
- **`--router-id`** (required) is the speaker's BGP identifier, another one
  for each replica. A reflector does not show a leader the routes of a
  predecessor with the same one, and a [Fence](#fencing-a-lost-host) would
  not wait for them.
- **`--fabric-mtu`** (default 1500) is the underlay's MTU. A Network's MTU
  is at most this minus 50.
- **`--fabric`** (default `default`) is the ComputeCell label value.
- **`--namespace`** (default `ectobase-evpn-system`) holds the
  FabricSubjects, the `FabricEpoch` and the Lease.
- **`--state-kubeconfig`** (default: the Kubernetes cluster under central) is the
  API server these three are in. Choose it before the first VM.
- **`--cell-certificate-dir`**, **`--known-cells`** and **`--known-cells-configmap`**
  (all required) are how the controller reaches the cells and remembers them. See
  [Cells](#cells).
- **`--provider-lease-namespace`** (default `ectobase-system`) holds the
  networkprovider's provider Lease, `network-plugin.evpn.ectobase.dev`. It
  must equal the core controller manager's `--provider-lease-namespace`,
  where central looks for it.
- **`--leader-elect`** (default true) should stay on.
- **`--runtime-endpoint`** is the in-process NetworkRuntime socket.
- **`--health-probe-bind-address`** (default `:8091`; `0` is off) serves
  `/healthz` and `/readyz`. Both say that the process runs, and nothing about central:
  see [When central is not served](#when-central-is-not-served). A bare IPv6 address with a port (such as
  `$(HOST_IP):8091` on an IPv6 node) is split at the last colon.

### Agent

- **`--vtep-address`** (required, IPv4) is the host's underlay address.
  It is used as:
  - the VXLAN source;
  - the BGP identifier and session source;
  - the next hop of the host's routes;
  - the VTEP of every binding (below).

  It also has to be among the addresses the host's computelet reports: a
  Commit that names another VTEP is refused.

  An attachment keeps its node for its whole life, so the agent refuses
  to start with another `--vtep-address` while `node.json` has
  attachments. It may change only on an empty host, or with a reboot.
- **`--tap-queues`** (default 1) is the queue pairs of every tap. Above 1,
  the taps are multi-queue. The ERI's Attach carries no queue count, so
  this one flag applies to every tap. It must match what
  cloud-hypervisor opens.
- **`--endpoint`** (default `unix:///run/ectobase/plugins/evpn-node.sock`)
  is the agent's socket, in the directory where the computelet finds its
  plugins.
- **`--fabric`** (default `default`) is the fabric the host is on: the
  attribute `evpn.ectobase.dev/fabric` the agent advertises, which network
  classes select by. Set it to the controller's `--fabric` (the cells'
  label). A plain string of at most 64 characters, without an `int:`,
  `bool:` or `version:` prefix.
- **`--state-dir`** (default `/var/lib/ectobase-evpn`) holds `node.json`,
  the record of the host's attachments. It must outlive the agent's process
  and pod: the record is what keeps running guests connected over an update.
  See [Failure behaviour](#failure-behaviour) for a reboot.
- **`--sysctl-dir`** (default `/proc/sys/net`) is where the agent sets
  its devices' sysctls. In a container, mount the host's `/proc/sys/net`
  elsewhere and point this there (the chart: `/host/proc/sys/net`).

### Bindings and repeated Attaches

What an Attach answers to core is the attachment's **binding**, opaque to
core: `{"vtep":"192.0.2.11","mac":"0a:…"}`, the host's `--vtep-address` and
the MAC of the grant's context. Core hands it to the backend's Commit,
which decodes it strictly (exactly those fields, in that form) and refuses
the grant as a conflict when it does not decode, when the MAC is not the
lease's, or, for a new attachment, when the VTEP is none of the addresses
the host reports. A refused Commit originates no route.

The binding depends on nothing but the grant and the host, so the same
attachment gets the same bytes at every Attach, after an agent restart too.
The agent declares its Attach safe to repeat: a repeated one answers as
the first did, and one that arrives after its Detach is refused
(`node.json` keeps a tombstone). A Detach is answered OK only once the
attachment's tap is gone, also if `node.json` was lost and does not have it. The
devices of its VNI go with the VNI's last tap or, if the kernel refuses, with a
later repair (every 10 s). A tap that a VM has open keeps them, also one that
`node.json` lost.

### What the hosts' reports say

The controller assesses every host for central at least every 10 s, and
central places no Machine with an evpn interface on a host that is not
ready (the HostProviderStatus objects, condition `Ready`):

| Reason | Meaning |
|---|---|
| `ProviderUnavailable` | No route reflector is connected to the controller: no host is ready. Running attachments go on (see [Failure behaviour](#failure-behaviour)). |
| `NoHostAddress` | The host reports no IPv4 address, so nothing says which VTEP is its. |

A report does not say whether the host's own agent runs or has its
sessions: core learns from the host whether the agent answers, and the
agent logs the rest.

A lost host that is back is ready at once: a Fence leaves nothing on the host
that would have to end.

Every report declares the exclusion guarantee, whose extent is the section
[Fencing a lost host](#fencing-a-lost-host). Its fence integrity is
unhealthy, with an incident `undecodable-<name>`, while a stored FabricSubject
cannot be decoded: what that one fences is unknown.

A cell that is served directly gets reports of its own hosts only, and its
incident is `undecodable-subject`: which one is central's to know.

### Cells

Central delegates a Machine's interface to the cell it runs in, for a
range of epochs. The cell then commits, withdraws and fences those epochs
itself, and central no longer does, until it ends the delegation by fencing
or releasing the whole range. The backend judges every call by what it
stored with the subject. This is about **network authority**: whose word
decides which host an address is announced from. It says nothing about who
may write a disk.

The backend tells central that it takes delegations (the capability
`eri.ectobase.dev/delegation`), and the controller serves every cell directly, over the
cell's own API, with one client certificate for all of them. `--cell-certificate-dir=DIR`
holds it, `tls.crt` and `tls.key`: `system:provider:evpn.ectobase.dev` in the group
`ectobase:cell-providers`, of the providers' CA. The controller does not start without it.
A renewed one needs no restart.

Which cells there are the controller reads from the ComputeCells in central's ectobase
apiserver: a new one,
another address or another CA needs no change here and no restart. A host address outside
a cell's `hostRanges` is refused before it reaches the backend. Core's
`docs/deployment.md`, *A provider that serves cells directly*, says when a cell is served
and when no more.

The leader keeps the cells it knows in a ConfigMap of the Kubernetes cluster under central
(`--known-cells-configmap=NAMESPACE/NAME`), which is also mounted (`--known-cells=DIR`).
A controller that starts, or a standby that takes over, while central is away reads them
there and goes on.

The chart sets all three flags. The certificate is in the Secret
`<release>-controller-cells` of `ectobase-providers`: with `certManager.enabled`
cert-manager issues it, with the Issuer `ectobase-provider-ca` that core's central chart
makes; otherwise fill the Secret before the install. An install or upgrade into a cluster
that lacks the Issuer or the Secret fails and says so. `--state-kubeconfig` below is
`controller.state.kubeconfigSecret`: what that API server needs is then in the ConfigMap
`<release>-controller-state`.

**Where the state is.** A cell's recovery needs the cell's own API, a route
reflector, and the *state API*: the one with the FabricSubjects, the
`FabricEpoch` and the leader-election Lease. By default that is the
kube-apiserver of the Kubernetes cluster under central. The cells then do
without central's controllers and without central's ectobase apiserver, but not
without that kube-apiserver; the controller warns of it at its start. To go on
without that too, give `--state-kubeconfig` another API server, with the
CRDs `fabricsubjects` and `fabricepochs`, the namespace `--namespace`, and
the Role of that namespace ([RBAC](#rbac)). In the Kubernetes cluster under
central the Role then needs only `get` on `fabricepochs`.

- **Choose it before the first VM.** The state is not moved. A state API
  without a `FabricEpoch` is taken for a new fabric only when the Kubernetes
  cluster under central has none either, so the first start needs that one:
  - it has one: the controller refuses to run and names it. If the fabric
    really starts anew, delete it there;
  - it does not answer, or forbids the question: the controller waits
    and logs `not serving yet`.
- **Back it up, and never restore an old copy while Machines are
  delegated**, nor delete a FabricSubject: the record is what keeps a
  fenced epoch out. An old copy also brings back the routes of holders fenced
  since then, each until core commits a later epoch of its Machine. A subject
  whose record is gone refuses its cell (`NOT_DELEGATED`) while its Machine
  exists. That includes a Machine that was restored in central's ectobase apiserver
  while the state API was not: its cell stays refused until the Machine has a new delegation.
- **One state API per fabric.** Two installations with different ones on the
  same fabric do not know each other's fences.

**One installation serves every cell.** Library, speaker and backend run
under one leader election, so one controller per cell is not supported. All cells share
the leader: while it restarts,
no cell's Fence completes (about the lease duration, 15 s, plus its start),
and running guests are not affected. A cell whose API is away delays no
other.

**While central's ectobase apiserver is away**, and the state API answers, the
leader goes on, one can start and take over, and the cells recover their Machines. What
serves central waits until it is back: no new lease or delegation is made, and nothing is
collected. The same holds while the whole Kubernetes cluster under central is away, if the
state API is another one; then no new Network gets ready either.
**If the state API is away**, nobody leads and nothing changes in the fabric, but it stays as it is (see
[Leader election](#leader-election)).

**What a cell cannot do.** Its Commit must name a host, by name and UID, that
was assessed for that cell, and one of that host's addresses as the VTEP.
Errors to a cell name no other subject. A subject is one object of the state
API, so a cell's calls stop growing it early, and central's Fence always fits:
a Commit is refused (`RESOURCE_EXHAUSTED`) once the subject has 256 KiB, and
the Withdraw of an attachment that was never committed at 512 KiB. A Fence, or
the Withdraw of a committed attachment, is never refused for its size.

### Fencing a lost host

Core fences a lost host's Machines one by one. A Fence withdraws the routes of
its Machine's interface up to the fenced epoch, for good, on whatever host they
lead to. It needs no address of the host, and nothing the lost host would have
to do: hosts never originate routes, and the others take a frame only from the
VTEP its MAC is routed to (see [Who may send](#who-may-send)). So the fenced
holder is neither sent to nor heard any more, and its MAC and address are free
for the Machine's next epoch, or for another Machine.

**A Fence touches no other Machine.** The lost host's others keep their routes
until their own Fence, and if that host still runs, they stay reachable and can
send. A Machine that core does not fence (it holds the recovery while most hosts of
the cell are lost, say) therefore stays on the fabric for as long as its host has it
there. The VTEP
gets a VNI's flooded frames until its last Machine in that VNI is fenced.

**What Fence OK means for the traffic.** The old holder's routes are
withdrawn for good, and every host drops its frames as soon as it has
applied that. OK does not wait for the hosts. A host that has lost its
reflectors, or whose agent is down, keeps its last state until it is back:
until then its guests may go on talking to the old holder, and do not hear
the new one.

OK does say that the controller has withdrawn the route at every reflector it is
connected to, and that none of them still has a previous leader's. They keep a lost
leader's routes for a while, so **within 30 s after a leader change (about 40 s if
the old leader's host died, or that leader was frozen) a Fence can wait for the rest of that time** (see
[Leader election](#leader-election)). At any other time it costs nothing more.

**On the old host itself** the fabric cuts nothing off: its guests reach the
old holder, and each other, over the host's own bridge until the holder is
detached. The Detach removes the tap, its DHCP server and its entries, and the
VNI's devices with the last attachment. From then on the host follows the
MAC's route like any other.

**A host that is back needs no cleanup in the fabric.** It is ready, new epochs
are committed there at once, and an attachment that was fenced stays fenced: its
late Commit is refused (`FENCED`). There is no time to run out.

**When the Fence object goes**, it does not wait for evpn. What stays is the record that
the epoch is over, which blocks no host. So evpn's entry on the Fence
(`status.enforcers`) says `Lifted` as soon as it says `Enforced`, also while the host is
still lost. A late call, for a Machine that is gone too, announces nothing. If an operator
forces the end of a Fence (`runtime.ectobase.dev/force-lift`), evpn still withdraws the
routes first. While no reflector is connected, or one still has a previous leader's route
of the holder, that end waits as well.

**The computelet's `--storage-address` must list the host's
`--vtep-address`.** The default does (every global unicast address of the
host). When it is set, give it once per address, the storage network's and
the VTEP, for example
`--storage-address=10.0.1.11 --storage-address=192.0.2.11`, or use one
address for both. A host that does not list it gets no evpn interface: the
Commit is refused with a message that names the VTEP and the addresses. A
Fence does not use them.

## RBAC

`deploy/rbac/ectobase-evpn-controller.yaml` is the controller's complete
set of permissions. It is the chart's `templates/controller-rbac.yaml`
rendered for the release `ectobase-evpn` in `ectobase-evpn-system` (`make
rbac`; `make test-chart` fails when it is stale): edit the template.
`cmd/ectobase-evpn-controller`'s run test and the end-to-end test run the
controller with exactly these permissions, through impersonation.

- **ServiceAccount:** `ectobase-evpn-controller` in `ectobase-providers`,
  the plugin's registered provider identity (see [Steps](#steps)). Rename
  it throughout if your identity differs, and `ectobase-evpn-system` if
  your `--namespace` does.
- **Core's ClusterRole `ectobase-network-provider`** (made by core's
  central chart, bound here): what core's networkprovider does in the
  controller, and events.
- **ClusterRole of its own:**
  - `networks` and `networks/status`;
  - `networkleases`, `networkaddressclaims` and `networkvniclaims`;
  - `machines` (get, and list: the backend deletes the FabricSubjects of
    gone Machines, and a lease stays while its Machine wants it).
- **Role in `--namespace`:**
  - `fabricsubjects` (read through an informer: list and watch; deleted
    once their Machine is gone);
  - `fabricepochs`;
  - `coordination.k8s.io` `leases`.

  With `--state-kubeconfig` this Role belongs in that API server, for the
  identity in the kubeconfig, and the Kubernetes cluster under central keeps `get` on
  `fabricepochs`.
- **Role in `--provider-lease-namespace`** (`ectobase-system`): the
  provider Lease `network-plugin.evpn.ectobase.dev` (get, update, patch),
  and creating `leases`: core's admission policy lets this identity create
  only that one. Rename the namespace if the core controller manager's
  `--provider-lease-namespace` differs.
- **Role in `ectobase-providers`:** get and update on the ConfigMap
  `ectobase-evpn-known-cells` and no other, which the manifest makes empty: the cells
  the controller knows ([Cells](#cells)).

The chart's registration Job has an identity of its own,
`<release>-register` in the release's namespace. It may get and update the
NetworkPlugin `evpn.ectobase.dev`, create NetworkPlugins, and get the
controller's ServiceAccount, and nothing else.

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

- send VXLAN frames into any VNI, towards MACs it knows, as a MAC that is
  routed to it, or with the VTEP address of the host a MAC is routed to
  forged as their outer source (there are no underlay ACLs yet);
- answer for, or drop, the traffic of the attachments it hosts;
- read every route;
- have the backend originate routes for its own grants, with their leased
  MACs, towards one of the addresses it reports: a new attachment's
  binding that names another VTEP, or any binding with another MAC, is
  refused (see [Bindings and repeated Attaches](#bindings-and-repeated-attaches));
- through a compromised computelet, which reports both the bindings and
  the host's addresses: claim another host's VTEP as its own. Its grants'
  routes then lead to that host. Nothing but the host's own word says which
  addresses it has.

**It cannot:**

- announce routes, for itself or for other hosts;
- learn the originators' password;
- move another host's MAC (the other hosts' entries are static and sticky,
  and what their VXLAN devices learn decides nothing);
- keep a fenced Machine on the fabric, unless it forges the VTEP of the host
  that has the Machine now: the Machine's route goes, and the other hosts drop
  their entries for it and its frames. A compromised host is also never sent
  unknown unicast, because the VXLAN ports do not flood it.

### Who may send

A host takes a frame from the fabric only from the VTEP that its source MAC
is routed to. The present routes are the whole list: a Fence, a Withdraw or
a promotion elsewhere takes a sender off it, and a new Commit puts it back,
on a host that returned under a new generation too. There is no block that
would have to be lifted. Two kernel settings on `vx-<vni>` do it, with the
entries the agent writes anyway:

- its bridge port is **locked**: a frame whose source MAC has no entry on
  that port is dropped. Such a MAC has no route, or lives on this host;
- the device **learns**: a frame whose source MAC has a static entry for
  another VTEP is dropped. The MAC's holder is on a third host.

`bridge fdb show dev vx-<vni>` may list learned entries (without
`permanent`), of senders that were dropped. They decide nothing: no guest's
frame follows them, a route replaces them, and they are gone after 300 s.
`ip -d link show vx-<vni>` shows `locked on`, and no `nolearning`, while the
check is on (the `learning off` it prints is the bridge port's own).
The agent turns them on again within 10 s, if it is synced.

An agent that replaces an older one keeps its devices, and turns the check on
only once it has written every entry of the VNI, so that no routed sender is
cut off. While one entry cannot be written, the VNI stays unchecked, however
long that takes: any host of the fabric may send into it, as before the
upgrade. The agent tries again at least every 10 s, and each time logs
`reconciling the FDB` with the VNI, `its senders stay unchecked` and the entry
that failed. A VNI whose devices this agent made is checked from the start.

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

Learning is off on every bridge port (the VXLAN device's own learning is
another setting, see [Who may send](#who-may-send)). The guest's MAC is a
static, sticky entry on its tap, and every remote MAC a static, sticky
entry on `vx-<vni>`, so a guest cannot take another guest's traffic.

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
- **A lost but still running host.** Its own local guests keep reaching
  each other on its bridges, since a Fence acts on the fabric, not on the
  lost host. A host that no longer follows the fabric still takes its frames
  (see [Known gaps](#known-gaps)).
- **No host firewall rule** (`nft` input drop on `br-*`) is installed,
  because the bridge's tc drop covers that. It was not verified rootless.
  The agent's nftables table only marks tenant frames untracked (see
  [br_netfilter, kube-proxy and host firewalls](#br_netfilter-kube-proxy-and-host-firewalls)).
- **The host's filter rules** still see tenant frames where
  `br_netfilter` calls iptables, and one that drops forwarded traffic
  drops them (same section).

### One Network per bridge

A VNI has one bridge on a host, and what hangs on one bridge can reach each other. A
deleted Network's VNI is free at once, while a host that was cut off may still run a
Machine of it. So the agent gives a bridge to one Network only. An interface of
another Network with the same VNI waits until the last interface of the first is
detached and its bridge is gone. There is no time limit, and a restart of the agent
changes nothing: the bridge itself carries its Network's UID, also if `node.json`
was lost. After a reboot of the host there is no bridge.

- **What you see.** The new Machine's instance is `Ready=False`, reason `Conflict`:
  `another network still uses VNI <n> on this host`. The agent's log says once which
  attachment, Machine and Network it waits for (`an interface waits`). Core tries again
  every 10 s, and other hosts are not affected.
- **What to do.** Usually nothing: the host lets go of the old interface once its cell
  tells it to. If it does not, stop the VM that the log names.
- **Updates.** Attachments made before the agent knew of this name no Network. They go on
  running and keep their VNI's bridge for themselves: a new interface, also of the same
  Network, waits on that host until they are gone. A context without a Network is refused
  for a new attachment (`Ready=False`, reason `Invalid`), as after a reboot of the host:
  `recover` gives the Machine a new one. Upgrade the controllers first.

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
- **MACs come from the lease only.** A Machine cannot ask for one: the
  grant's context carries the lease's, and the agent and the backend take
  no other.
- **MAC conflicts.** A Commit whose MAC another interface's live
  attachment already has on the VNI (a lease deleted by hand and its MAC
  taken again) is refused as `CONFLICT` with a message starting `MACInUse:`. Core
  shows it on the grant as `Ready=False/BindingConflict` with that
  message, and retries it every resync interval.
- **The backend's subjects.** The backend keeps one `FabricSubject` per
  interface. It deletes the subjects whose Machine is gone (listed live,
  every `--collect-interval`), whose attachments are all withdrawn, and
  whose delegations to cells all ended; a
  Machine UID is never used again. Late calls for such a Machine are still
  refused, because the backend asks central whether the Machine exists before it
  accepts a new delegation, and before it tells a cell that it has none. For a
  Machine that is gone the answer is `DELEGATION_ENDED`. That costs one list of
  the Machines for each new delegation. While central does not answer, those two
  answers are `Unavailable`; a cell whose delegation is on record never waits
  for it. Its verbs cost the same whatever the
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
   never talks to a backend whose speaker is down);
4. the Network controller.

**What serves central may be down while the rest goes on.** The networkprovider has a
connection to central and one to each cell. One that ends starts again 2 s later, for as
long as this replica leads, and the others go on; the Network controller does the same.
The speaker keeps its sessions meanwhile, and a new leader announces the fabric from the
stored state, so running guests keep their network. No Commit, Withdraw or Fence of
central is answered until central is served again; what came meanwhile is then carried
out.

Followers only stand by: no controller, no speaker. The Lease, the token and
the stored state are all in the state API ([Cells](#cells)). So no leader stops when
central's ectobase apiserver is lost, and when the Kubernetes cluster under central is lost
only if the state is there, as it is by default.

**A leader that cannot renew its Lease freezes.** It logs reason `Frozen`, stops
steps 2 to 4 and refuses every verb, but its speaker keeps its sessions and the
routes it has sent. So the hosts keep the fabric as it was, for as long as the
state API is away. The process goes on, `/healthz` answers, and it campaigns again:

- If it gets the Lease back, it leads again as after a restart, with a new speaker
  at the same address.
- If another replica leads, it lets go: it logs reason `Deposed`, abandons its
  speaker and exits. It learns of the other one from the Lease or, if only this
  replica is cut off from the state API, from the other one's routes at a
  reflector. It looks at those only once it had led for the hold time and the
  graceful-restart time (39 s), when the leader before it has none left.
- A session that comes back while it is frozen gets no routes, only an
  End-of-RIB: the replica may have missed a Fence.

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
  `Deposed`, abandons its speaker (it does not freeze) and exits non-zero. systemd or
  Kubernetes restarts it as a follower.
- **Deleting is harmless.** Deleting the Lease or the `FabricEpoch` does
  no harm: the next leader (with `--state-kubeconfig`, once central
  answered it) re-creates the counter above every stored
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
synchronised clocks. A failed check cancels the leader's part, and the speaker
freezes (above): two replicas may have routes at the reflectors, but only one of
them can change any.

**Residual windows:**

- **Stale routes after a leader loss.** The reflectors keep a lost
  leader's routes for the graceful-restart time, **at most 30 s** after
  its sessions drop. The sessions drop:
  - at once when the process exits, or a frozen leader lets go;
  - after the 9 s hold time when its host dies, so **at most 39 s** in
    all.

  The new leader originates the very same NLRIs (the RD is the VTEP's,
  not the backend's), so in the common case nothing changes for the
  hosts.
- **A Fence during the handover waits**, also while a frozen leader still has its
  sessions. The new leader records it and withdraws its own routes at once. The
  old leader's copy then takes their place at the reflectors until those 30 s
  end, and the hosts go on reaching and hearing the fenced holder. So until then the Fence is `Unavailable`, with a
  message that names the previous leader's route, and is not `Enforced`; core
  asks again, which writes nothing.
  - The reflectors send every originator the others' copies of each route
    (ADD-PATH), so the leader sees the old copy before it withdraws its own
    route. It takes none of them into its table.
  - The Fence waits only for routes of its own Machine's interface at or below
    the fenced epoch. If the old leader had none, it does not wait.
  - It also waits while a connected reflector cannot say what it has: until
    its End-of-RIB has arrived, and for as long as it has no ADD-PATH (an older
    reflector, or one that does not list the replica as an `--originator`).
  - A controller that starts again at the same address, as a single replica
    does, waits for nothing: with its End-of-RIB its new routes replace what
    the reflectors kept. A handover to another replica leaves the old copy
    also when it was planned, as the leader never withdraws its routes
    before the next one has announced them.
  - A reflector that the controller has no session with is not asked, and a Fence
    does not wait for it. It keeps the fenced route for the graceful-restart time
    (30 s, 39 s if the connection broke silently), and so does every host with a
    session to it, also one that has a session to another reflector.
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
    programmed, and only updates wait. A Fence waits too (above), also with
    another reflector connected.
  - With two reflectors, restart them one at a time: the agents stay
    synced through the other.
  - An empty speaker on the followers was rejected: its End-of-RIB would
    purge the old leader's stale routes before the new leader originated
    them.

### When central is not served

`/healthz` and `/readyz` say that the process runs. They do not say that central is
served: the controller serves the cells all the same, and a restart would not help. A
mistake that stays, such as a missing permission or a wrong address, looks like an outage.
Look here:

- **The leader's log** shows every case, with the error:
  - `the connection ended; starting it again` with `connection=central`: every few seconds
    while central's ectobase apiserver does not answer a new connection, every two minutes
    while a permission to list or watch is missing (`Failed to watch` names the resource);
  - `the API does not answer; asking again until it does` with `api=central`, and then
    `the round of host assessments is incomplete`: the apiserver went away from a
    connection that was up;
  - `renewing the provider Lease`: the permission on that Lease is missing;
  - `the Network controller ended; starting it again`: new Networks do not get ready.
- **The provider Lease** `network-plugin.evpn.ectobase.dev` in `--provider-lease-namespace`
  (`ectobase-system`), in the Kubernetes cluster under central. Its annotation
  `runtime.ectobase.dev/assessment-sequence` rises about every 10 s while central is served,
  and stands still in each of the first three cases above. Its `renewTime` says less: it
  goes on while a permission to list is missing, and when the apiserver goes away from a
  connection that was up. It stops when no replica leads, when a new connection gets no
  answer, and without the permission on the Lease.
- **The Machines** show `NetworkReady=False/NoProvider`, and their Pending grants
  `ProviderAvailable=False/NoProvider`, once `renewTime` is more than 40 s old, and only
  then. So a missing permission to list does not show there: the grants stay Pending
  without that reason.
- **The cells** (`status.servingProviders` of each ComputeCell) show the other side: which
  providers serve the cell. `evpn.ectobase.dev` stays there while only central is not
  served, and is missing where the controller does not reach the cell.

```
kubectl -n ectobase-system get lease network-plugin.evpn.ectobase.dev -o yaml
kubectl get computecells -o custom-columns='CELL:.metadata.name,SERVED BY:.status.servingProviders[*].name'
```

## Failure behaviour

- **A reflector outage.** The hosts' kernel FDB stays as programmed, and
  forwarding continues.
  - With no reflector connected to the controller, every host is reported
    not ready (`ProviderUnavailable`): central places no new evpn
    interface. Nothing that runs is disturbed: no grant changes and no
    route is dropped from the stored state. Withdrawals wait too: a Fence
    is recorded at once, but answered `Unavailable`, and so not
    `Enforced`, until a reflector is connected and takes them.
  - An agent programs only while synced: a session is established and its
    End-of-RIB has arrived. Changes therefore wait until a reflector is
    back. Until then a host hears a Machine that moved, or a new one, no
    more than it reaches it, and still hears one that was fenced.
  - With two reflectors, one is enough. A controller that starts while the
    other is down announces its routes within 5 s of connecting.
  - A reflector exits without a NOTIFICATION, so its peers keep its routes
    for its graceful-restart time.
  - A restarted reflector sends its End-of-RIB only after its originators
    have sent their routes, or after `--deferral-time`. It does not wait for a
    controller that restarts too (see [Known gaps](#known-gaps)).
- **A backend (controller) restart or leader change: no blackhole.**
  1. The new leader rebuilds every route from the FabricSubjects.
  2. It syncs them into its speaker.
  3. Only then does it connect to the reflectors.

  Its End-of-RIB, which ends the reflectors' graceful-restart wait, comes
  with all its routes, and the reflectors keep the old leader's routes
  until then. The end-to-end test's reflector restart answered 100 of 100
  pings.
- **A lost host.** Core's lifecycle controller issues a Fence with reason
  `HostLost` for each of its Machines. The backend withdraws the fenced epochs'
  routes for good, and the other hosts drop their entries for them within
  moments (see [Fencing a lost host](#fencing-a-lost-host)). A host that comes
  back serves new grants at once.
- **The stale-route filter.** A reflector that dies without a
  NOTIFICATION leaves its routes at the hosts as stale. While another
  session keeps the agent synced, the agent ignores stale paths, so a
  route the backend withdrew (for example a Fence) does not keep its FDB
  entry through a dead reflector's stale copy. When the last session ends, the
  routes become stale one by one: an agent that reads them in that moment throws
  the reading away, and keeps its entries.
- **A reboot of the host.** The taps and bridges are gone, and so are the VMs.
  The agent sees that the kernel's boot id is another one than `node.json`
  has, and starts with an empty record: it makes a device only once core
  attaches an interface again. A Detach of an attachment of the earlier boot
  is answered OK. The record is kept, as after a restart of the agent alone,
  if that is in doubt: the boot id cannot be read, the file has none (an
  earlier version wrote it), or the host still has a device of the agent
  although the boot id differs. The last is logged as an error (`node.json is
  of another boot of the host, but …`): find out why the id changed. A kind
  node that is restarted has the boot id of its host, so its record is kept,
  and its devices are made again until core detaches them.
- **An agent restart.** The kernel's taps, bridges and FDB stay, and
  running VMs keep their connectivity. The agent:
  - re-adopts its devices from `node.json`;
  - restarts the DHCP servers;
  - removes temporary files (`.node.json-*`) of a write that was cut off;
  - sweeps marked devices of no attachment, a bridge that lost its VXLAN
    device included, and does so again every 10 s. A tap a VM still has
    open (a queue attached) stays until it is closed, with its VNI's
    devices, and is logged as an error once (`a tap of no attachment is in use by a VM`).
    Its guest is one the host no longer knows (a lost or replaced
    `node.json`): stop that VM, or attach its interface again. A Detach
    of its attachment, which comes once the VM is gone, removes it too;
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
  - Each other host hears the source until it has applied the promotion,
    and the target from then on. What the target sends before is dropped,
    where it used to arrive; answers to it went to the source until then
    all the same, so a round trip takes no longer to come back. In a
    namespace test with one reflector on one machine, that was 1 to 10 ms
    after the promotion.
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

## What stays, and who removes it

This is evpn's part of core's guide *Who cleans up what* (`docs/cleanup.md`). What is
below in bold has no end of its own.

In the cluster of the controller:

| State | Removed when, and by whom | If it stays |
|---|---|---|
| Address and MAC of an interface (`NetworkLease`, `NetworkAddressClaim`) | by the controller, once the last grant is released and the Machine is gone or no longer has the interface on this Network | see [IPAM](#ipam-leases-and-their-lifetime) |
| Route of an attachment | by the controller, when core withdraws or fences the attachment | a Machine that core forgot, for example after its database was restored, **stays announced until an operator removes it** |
| Record of an interface (`FabricSubject`): its epochs and its attachments | the record: by the controller, about `--collect-interval` after the Machine is gone, once all its attachments are withdrawn. An ended epoch's entry goes earlier: with the first change after a later epoch is active, or after its Fence, once no reflector shows its route any more. An attachment that was withdrawn before its Commit leaves some 40 bytes **until the Machine is gone** | nothing to do: the record stays at a few entries. The epochs alone then refuse a late call of an ended one. The id of a dropped attachment at a new epoch is no `CONFLICT` any more; core never sends that |
| Record of an interface that was delegated to a cell | like any other record, but only once every delegation on it ended. One that stands keeps it, whatever became of the Machine. A cell cannot fill it | do not delete it while its Machine exists |
| VNI of a Network (`NetworkVNIClaim`) | with the Network. If somebody removed the Network's finalizer by hand, **the claim stays until the range is full;** then the controller removes it | harmless; it may be deleted if its Network is gone |
| Counter of the leaders (`FabricEpoch`) | never: there is one | do not delete it |

On a host:

| State | Removed when, and by whom | If it stays |
|---|---|---|
| Tap and DHCP server of an attachment | by the agent, at the Detach. A reboot ends them too | a tap that no record names is removed by a sweep every 10 s, unless a VM has it open: stop that VM ([Failure behaviour](#failure-behaviour)) |
| Bridge and VXLAN device of a VNI | by the agent, with the VNI's last tap | as above |
| Record of a detached attachment, in `node.json` | **not before the next reboot of the host.** After one the agent begins empty | about 330 bytes each. An Attach takes longer as the file grows: 10 ms with an empty file, 136 ms with 10,000 entries, measured once |
| Temporary files `.node.json-*` | by the agent, at its start | – |

## Known gaps

**Out of scope (later slices):**

- No L3: no gateway, routing between Networks, egress or NAT.
- No IPv6, DHCPv6 or DNS.
- No security groups.
- No ToR / EVPN interop: only the hosts are VTEPs.
- Only tap devices: no vhost-user, VF or vDPA.
- No underlay ACLs.

**Known gaps of the implementation:**

- **Records of ended attachments grow** with churn, on the hosts, until their
  next reboot. See [What stays, and who removes it](#what-stays-and-who-removes-it).
- **A host that does not follow the fabric still hears a fenced holder.**
  One without a session to a reflector, or whose agent is down, keeps its
  entries, and with them the list of [who may send](#who-may-send), until it
  is back. Fence does not wait for it, and does not name it. The other hosts
  drop the fenced holder's frames as soon as they have applied the
  withdrawal. See also the guard's [not covered](#guest-isolation) list.
- **A Fence can take 30 s right after a leader change**, about 40 s if the old
  leader's host died or that leader was frozen, and as long as a restarted reflector holds back its
  updates (see [Leader election](#leader-election)).
- **All reflectors start again while no controller is there.** If none comes for
  longer than `--deferral-time` (30 s), the reflectors call the fabric empty, and
  the hosts drop their entries until the controller is back: VMs on different
  hosts do not reach each other in that time. If it is back sooner, they lose them
  for the moment that the routes take to arrive. With
  [two reflectors on two nodes](#steps) that takes an outage of both, or a restart
  of both in turn: restart the second one only when a controller is there.
- **No controller for longer than its graceful-restart time**, while reflectors
  run: they drop its routes after `--bgp-graceful-restart-time` (30 s), and the
  hosts drop their entries until a controller is back. A second reflector does not
  help. A second controller replica helps when the leader's process or node is gone,
  as it takes over sooner, but not while the state API is away (next).
- **The state API is away, and more goes wrong.** The leader keeps the fabric as it
  was (see [Leader election](#leader-election)). If its process or node goes as
  well, the hosts lose their entries after 30 s, and if its session with a
  reflector breaks, that reflector drops the routes. If only the leader is cut
  off from the state API and shares no reflector with its successor, a fenced route
  stays at the old one's reflector until a connection is back.
- **One queue count.** A tap's queue count is the agent's
  `--tap-queues`, not per interface.
- **A host's addresses are its own word.** A compromised computelet can
  claim another host's VTEP (see
  [What a compromised host can and cannot do](#what-a-compromised-host-can-and-cannot-do)).
- **Guests on the old host hear a fenced holder until its Detach.** That is
  so also when the host is back and follows the fabric. If the holder's MAC
  meanwhile went to another Machine elsewhere, at a lower epoch, that host's
  guests go on reaching the old one and do not hear the new one: a local
  attachment at a higher epoch wins over the route. Core has a returned host
  let go of all that was recovered or deleted meanwhile before it takes new work,
  which ends this.
- **Two live hosts with one VTEP address** look the same to every receiver: a
  fenced holder on one is heard as long as its MAC is routed to the other.
- **A fixed VTEP.** `--vtep-address` may change only on a host without
  attachments.
- **Old devices.** Devices made before the ifalias mark existed are not
  swept.
- **Slow updates after a reflector restart.** With follower replicas, a
  restarted reflector withholds updates for up to `--deferral-time`
  (forwarding is unaffected).
