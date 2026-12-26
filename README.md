# ectobase-provider-evpn

The ectobase network provider for per-tenant L2 networks over a host-only
BGP-EVPN/VXLAN fabric. It uses Linux bridges and VXLAN devices on the
hosts and GoBGP (v4, as a library) for EVPN, and it does its own IPAM and
DHCP. Machines on one Network reach each other across hosts, keep their
MAC and IPv4 address through a live migration, and are cut off the fabric
by a Fence without the lost host's help.

This is a simple reference dataplane. While its state API is away, the hosts
keep the fabric as it was. A production dataplane would keep a state of its own
at the edge, as OVN does, and reconcile a proper diff once central is back.

## Binaries

- **`ectobase-evpn-controller`** runs against central's kube-apiserver.
  Followers only stand by; the elected leader runs everything:
  - the `Network` controller (a VNI from `--vni-range`, the MTU, a
    finalizer, and the collection of leases whose Machine is gone);
  - the NetworkRuntime backend, which originates the fabric's EVPN routes
    through an embedded, originate-only GoBGP speaker;
  - core's networkprovider, with this provider's hooks (IPAM leases and
    the grant context `{vni, mac, ip, prefixLen, mtu}`).
- **`ectobase-evpn-rr`** is the route reflector, built on GoBGP. Run two.
  - It reflects only the controllers' routes.
  - It rejects every route a host sends.
- **`ectobase-evpn-node`** runs on each hypervisor host. It is the
  NetworkPlugin that core's computelet attaches interfaces through.
  - Each interface is a guarded tap on a per-VNI bridge (`br-<vni>`, with
    `vx-<vni>`), and the tap has its own DHCP server.
  - Its own nftables table keeps the bridges' frames out of the host's
    conntrack and NAT (kube-proxy, CNIs) under br_netfilter.
  - Core's computelet finds it by its socket,
    `/run/ectobase/plugins/evpn-node.sock`.
  - Its receive-only speaker takes the fabric's routes, which the agent
    programs into the kernel's FDB, bridge and neighbour tables.

## API (`evpn.ectobase.dev/v1alpha1`)

The CRDs are in `config/crd/bases`. Tenants write one kind:

| Kind | Scope | Written by | What it is |
|---|---|---|---|
| `Network` | namespaced | tenants | `spec.cidr` (IPv4, /16–/30, a network address) and an optional, immutable `spec.mtu`. Status: `vni`, `mtu` and conditions. |

The provider keeps the rest for itself:

| Kind | Scope | Written by | What it is |
|---|---|---|---|
| `NetworkLease` | namespaced | controller | One per machine interface and Network (machine UID + interface + Network): its MAC and IP, its Machine's name, and the grants holding it. It stays while its Machine has the interface on the Network, grants or not, so a recovery keeps the address. |
| `NetworkAddressClaim` | namespaced | controller | One per leased IP and MAC, named by the address. The apiserver then admits only one holder per address. |
| `NetworkVNIClaim` | cluster | controller | One per VNI in use, named by the VNI. |
| `FabricSubject` | controller's namespace, in the state API | controller (leader) | The backend's durable state for one subject, stamped with the leader's token. Deleted once its Machine is gone, its attachments are withdrawn and its delegations to cells ended. |
| `FabricEpoch` | controller's namespace, in the state API | controller (leader) | The `leader` counter that tokens are drawn from. |

The state API is central's kube-apiserver, unless `--state-kubeconfig` names
another ([Cells](docs/operations.md#cells)).

## Using a Network

```yaml
apiVersion: evpn.ectobase.dev/v1alpha1
kind: Network
metadata: {namespace: tenant, name: blue}
spec: {cidr: 10.10.0.0/24}
```

A Machine interface in the same namespace attaches with:

```yaml
attachment: {className: evpn, ref: {apiGroup: evpn.ectobase.dev, kind: Network, name: blue}}
```

- **Addressing:** the guest gets its address by DHCP. The network's first
  address is reserved (it is the DHCP server identifier). There is no
  router or DNS yet.
- **Isolation:** each Network is its own L2 domain, so CIDRs may overlap
  between Networks.
- **Limits:** a Network's name has at most 63 characters. Its MTU is
  `min(spec.mtu, --fabric-mtu − 50)`, fixed at creation.
- **What a guest may send:** only IPv4 from its leased address. IPv6,
  other static addresses and VLAN tags are dropped.
- **Addresses stay with the Machine:** every epoch of an interface (a live
  or offline migration, a recovery) gets the same MAC and IP, which go
  only once the Machine is deleted or drops the interface.
- **Deleting a Network** that Machines still use leaves it `Terminating`
  until the last of them is deleted or drops the interface. Meanwhile no
  new interface attaches to it, but its Machines can still be recovered
  and migrated.

## Architecture

```
central   ectobase-evpn-controller (leader)
            Network controller · networkprovider + hooks · NetworkRuntime backend
            └─ GoBGP speaker, originate-only ──iBGP──┐
                                                     ▼
          ectobase-evpn-rr ×2  (route reflectors: originators' routes only)
                                                     │ iBGP, receive-only
host      computelet ──NetworkPlugin──▶ ectobase-evpn-node ◀┘
            taps (guarded) · br-<vni> · vx-<vni> · DHCP · FDB from the routes
```

**Hosts never originate routes.** The backend derives every route from its
stored state, and only the leader originates:

- **Per attachment, a type-2 MAC/IP route:**
  - RD `<VTEP>:<VNI>`;
  - RT `<ASN>:<VNI>`;
  - next hop: the host's VTEP;
  - LOCAL_PREF 100, or 50 for a migration target until it is promoted;
  - the epoch as the MAC Mobility sequence number.
- **Per (VNI, host), a type-3 IMET route.**

A Fence therefore takes effect centrally, and needs no host to be named. It
withdraws the fenced epochs' routes, of its Machine alone. The agents then drop
their entries for those routes, and with them whatever the old holder still
sends: a host takes a frame only from the VTEP its source MAC is routed to. OK
does not wait for the hosts, and one that has lost its reflectors keeps its
last state until it is back.

The provider registers itself (the chart's Job names its ServiceAccount on
the NetworkPlugin `evpn.ectobase.dev`), and tells central which hosts it
can serve: none without a route reflector.

The controller serves every cell directly, besides central: a cell recovers its Machines on
another of its hosts while central's ectobase apiserver is away. By default the fabric's
records are in the Kubernetes cluster under central, which has to answer for that; [another
API server](docs/operations.md#steps) can hold them, chosen before the first VM.

[`docs/operations.md`](docs/operations.md) covers deployment, host
requirements, configuration, cells, RBAC, the trust model, leader election,
failure behaviour and the known gaps.

## Development

`nix develop` provides the toolchain.

Core and its `eri` module come from the Go module proxy at the commit
`go.mod` pins (`make bump-core REV=<core commit>` moves it: `go.mod`,
`go.sum` and `nix/vendor-hash`). For work across the repositories,
`make dev-workspace` writes `../go.work`, which uses the sibling checkouts;
`GOWORK=off` builds without it.

- **`make test`** runs every test without root:
  - the netlink, DHCP and data-path tests run as root of their own user
    and network namespace (`unshare -rn`);
  - the API, controller and backend tests run against envtest (the CRDs,
    plus core's aggregated apiserver for the controller and the
    integration test, which have a cell with an API server of its own too);
  - core's NetworkRuntime and NetworkPlugin conformance suites run against
    the backend and the agent.
- **`make test-vm`** runs the end-to-end test in NixOS VMs. It needs
  `/dev/kvm` with nested virtualization, and the sibling checkouts
  `../ectobase` and `../ectobase-provider-cloud-hypervisor`.
  - One VM runs the route reflector (as the example unit), central and the
    API of the hosts' cell in-process, with the controller binary running under the example RBAC.
  - Two hosts run cloud-hypervisor, provider-cloud-hypervisor and the
    agent (as the example unit), with br_netfilter calling iptables for
    every bridge and a masquerade rule for the tenants, as on Kubernetes
    nodes.
  - It covers DHCP with renew and rebind, isolation between overlapping
    Networks, a guest unable to reach its host, tenant traffic the hosts'
    NAT leaves alone, a reflector restart, a live migration and a host
    Fence.
- **`make generate`** regenerates the CRDs and the deepcopy code.
- **`make test-chart`** lints, renders and validates the Helm chart and
  checks its golden file, its CRDs and `deploy/rbac` (`make rbac`) are
  current; **`make images`** builds and loads the images, and
  **`make test-images`** runs them (and the node image's module loading);
  **`make kind-smoke`** installs the reflector and the agent into a kind
  cluster and checks them (see `docs/operations.md`).
- **`make vet lint`** run the static checks.
