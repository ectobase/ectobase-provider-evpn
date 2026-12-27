# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The end-to-end test (test/endtoend): rr runs the route reflector and the
# Go test, which runs central in-process (envtest's kube-apiserver and
# etcd, core's ectobase-apiserver), the API of the hosts' cell (another
# kube-apiserver and etcd) and this repo's controller binary with
# the example RBAC (deploy/rbac); each host runs provider-cloud-
# hypervisor's MachineRuntime and this repo's agent, and serves two probes:
# its VXLAN FDB (port 7104), its bridges' MACs and rx counters (7105),
# its taps' ifindexes and guard filters (7106), and one that restarts its
# agent and prints its PIDs before and after (7107).
# The reflector and the agents run as the example units (deploy/systemd)
# with a drop-in for their flags: every session has a TCP-MD5 password
# (the clients' for the agents, the originators' for the controller) and
# GTSM, and the reflector the short timers. The test reaches the hosts'
# sockets through forwarded ones. make test-vm puts the binaries, the
# units, the RBAC manifest, core's rendered central chart (its part of the
# RBAC) and the envtest assets in $ECTOBASE_VMTEST_BIN.
import os
import secrets

hosts = [hostA, hostB]
start_all()
for m in [rr] + hosts:
    m.wait_for_unit("multi-user.target")
bindir = os.environ["ECTOBASE_VMTEST_BIN"]
ip = {m.name: eth1(m) for m in [rr] + hosts}
run = "systemd-run --collect -p KillMode=process -p Environment=PATH=/run/current-system/sw/bin"
CLIENT_PW = "/etc/ectobase/evpn-bgp-password"
ORIGINATOR_PW = "/etc/ectobase/evpn-originator-password"
client_pw, originator_pw = secrets.token_hex(16), secrets.token_hex(16)


def unit(m, name, execstart):
    """Install deploy/systemd's name.service on m with execstart in place
    of its example ExecStart, and start it."""
    m.copy_from_host(f"{bindir}/{name}.service", f"/run/systemd/system/{name}.service")
    put(m, f"/run/systemd/system/{name}.service.d/e2e.conf", f"[Service]\nExecStart=\nExecStart={execstart}\n")
    m.succeed("systemctl daemon-reload")
    m.succeed(f"systemctl start {name}")


# The route reflector, for the hosts on the VLAN, with the backend (the
# controller, from 127.0.0.2) as its originator: the clients' and the
# originators' passwords, GTSM, hold 9 s and keepalive 3 s.
put(rr, CLIENT_PW, client_pw + "\n", "0600")
put(rr, ORIGINATOR_PW, originator_pw + "\n", "0600")
rr.copy_from_host(f"{bindir}/ectobase-evpn-rr", "/usr/local/bin/ectobase-evpn-rr")
unit(rr, "ectobase-evpn-rr", f"/usr/local/bin/ectobase-evpn-rr --router-id={ip['rr']} --clients=192.168.1.0/24 "
     f"--originator=127.0.0.2 --deferral-time=10 --hold-time=9 --keepalive=3 "
     f"--bgp-password-file={CLIENT_PW} --originator-password-file={ORIGINATOR_PW} --ttl-security-hops=1")
rr.wait_for_open_port(179)

# The migration CA and one certificate per host, as provider-cloud-
# hypervisor's e2e makes them.
rr.succeed("mkdir -p /tmp/pki && cd /tmp/pki && "
           "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout ca-key.pem -out ca.pem -subj /CN=migration-ca -days 2 2>/dev/null")
for h in hosts:
    rr.succeed(f"cd /tmp/pki && openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout {h.name}-key.pem -out {h.name}.csr -subj /O=ectobase:migration/CN={h.name} 2>/dev/null && "
               f"printf 'subjectAltName=IP:{ip[h.name]}\\nextendedKeyUsage=serverAuth,clientAuth\\n' > {h.name}.ext && "
               f"openssl x509 -req -in {h.name}.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -out {h.name}.pem -days 2 -extfile {h.name}.ext 2>/dev/null")
    for f, mode in [("ca.pem", "0644"), (f"{h.name}.pem", "0644"), (f"{h.name}-key.pem", "0600")]:
        put(h, f"/etc/ectobase/migration/{f}", rr.succeed(f"cat /tmp/pki/{f}"), mode)

FDB = "#!/bin/sh\nbridge fdb show | grep ' dst '\necho end\n"
BRIDGES = r"""#!/bin/sh
for d in /sys/class/net/br-*; do
  [ -e "$d" ] || continue
  echo "$(basename "$d") $(cat "$d/address") $(cat "$d/statistics/rx_packets")"
done
echo end
"""
TAPS = r"""#!/bin/sh
for d in /sys/class/net/ecto*; do
  [ -e "$d" ] || continue
  n=$(basename "$d")
  echo "$n $(cat "$d/ifindex") $(tc filter show dev "$n" ingress | grep -c ' bpf ')"
done
echo end
"""
RESTART = r"""#!/bin/sh
old=$(systemctl show -P MainPID ectobase-evpn-node)
systemctl restart ectobase-evpn-node >/dev/null 2>&1
echo "$old $(systemctl show -P MainPID ectobase-evpn-node) $(systemctl is-active ectobase-evpn-node)"
echo end
"""
# Kubernetes nodes, as far as bridged frames go: br_netfilter hands every
# bridge's IPv4 frames to the host's iptables and nftables (nix/vmtest),
# and a masquerade rule matches the tenants' traffic, as kindnet's did:
# hostA's in iptables-nft (kindnet's), hostB's in a native nftables table
# (kube-proxy's nftables mode). The test kernel has no iptables-legacy
# (ip_tables). The agent's nftables table keeps the tenants' frames
# untracked, so neither rule ever matches one (its counter stays 0), and
# the guests keep their addresses.
MASQUERADE = {
    "hostA": "iptables-nft -t nat -A POSTROUTING -s 10.10.0.0/24 -j MASQUERADE",
    "hostB": "nft add table ip host-nat && "
             "nft add chain ip host-nat postrouting '{ type nat hook postrouting priority srcnat; }' && "
             "nft add rule ip host-nat postrouting ip saddr 10.10.0.0/24 counter masquerade",
}
# The packets each rule masqueraded.
MASQUERADED = {
    "hostA": "iptables-nft -t nat -L POSTROUTING -n -v -x | awk '/MASQUERADE/ {print $1}'",
    "hostB": "nft list chain ip host-nat postrouting | awk '/masquerade/ {for (i = 1; i < NF; i++) if ($i == \"packets\") print $(i + 1)}'",
}

addrs = {}
for h in hosts:
    h.succeed('test "$(stat -fc %T /sys/fs/cgroup)" = cgroup2fs')
    h.succeed('test "$(sysctl -n net.bridge.bridge-nf-call-iptables)" = 1')
    h.succeed(MASQUERADE[h.name])
    for b in ["ectobase-ch-machineruntime", "ectobase-ch-relay", "ectobase-evpn-node"]:
        h.copy_from_host(f"{bindir}/{b}", f"/usr/local/bin/{b}")
    put(h, "/usr/local/bin/ectobase-fdb", FDB, "0755")
    put(h, "/usr/local/bin/ectobase-bridges", BRIDGES, "0755")
    put(h, "/usr/local/bin/ectobase-taps", TAPS, "0755")
    put(h, "/usr/local/bin/ectobase-agent-restart", RESTART, "0755")
    put(h, CLIENT_PW, client_pw + "\n", "0600")
    h.succeed(f"{run} --unit=machineruntime /usr/local/bin/ectobase-ch-machineruntime "
              "--firmware=$ECTOBASE_CH_FIRMWARE --cloud-hypervisor=/run/current-system/sw/bin/cloud-hypervisor "
              "--relay=/usr/local/bin/ectobase-ch-relay "
              # Live migration is off by default until qualified; the
              # LiveMigration stage opts in, with the min-uptime mitigation.
              "--disable-live-migration=false "
              f"--migration-listen=0.0.0.0:7461 --migration-advertise={ip[h.name]}:7461 "
              f"--migration-ca=/etc/ectobase/migration/ca.pem --migration-cert=/etc/ectobase/migration/{h.name}.pem "
              f"--migration-key=/etc/ectobase/migration/{h.name}-key.pem")
    # The agent's VTEP is the host's VLAN address, the one a computelet would
    # give as --storage-address (core's Host addresses), so a Fence's host
    # addresses name it.
    unit(h, "ectobase-evpn-node", f"/usr/local/bin/ectobase-evpn-node --vtep-address={ip[h.name]} --rr={ip['rr']} "
         f"--bgp-password-file={CLIENT_PW} --ttl-security-hops=1")
    # It writes its devices' sysctls: the unit must leave them writable.
    h.succeed('test "$(systemctl show -P ProtectKernelTunables ectobase-evpn-node)" = no')
    # Its ExecStartPre modprobes resolve (ExecSearchPath names NixOS's
    # /run/current-system/sw/bin) and succeed.
    pre = h.succeed("systemctl show -p ExecStartPre ectobase-evpn-node")
    assert pre.count("argv[]=modprobe ") == 9 and pre.count("code=exited ; status=0 }") == 9, f"the agent's ExecStartPre: {pre}"
    # The guests' DHCP and their ARP for the server identifier, on every
    # device: what the agent's DHCP server got on a tap (In) and sent (Out).
    h.succeed(f"{run} --unit=dhcp-capture tcpdump -i any -nn -e -l 'udp port 67 or udp port 68 or (arp and host 10.10.0.1)'")
    h.succeed(f"{run} --unit=fdb-probe socat TCP-LISTEN:7104,fork,reuseaddr EXEC:/usr/local/bin/ectobase-fdb")
    h.succeed(f"{run} --unit=bridges-probe socat TCP-LISTEN:7105,fork,reuseaddr EXEC:/usr/local/bin/ectobase-bridges")
    h.succeed(f"{run} --unit=taps-probe socat TCP-LISTEN:7106,fork,reuseaddr EXEC:/usr/local/bin/ectobase-taps")
    # Restarts the agent (the AgentRestart stage); never probed here.
    h.succeed(f"{run} --unit=agent-restart-probe socat TCP-LISTEN:7107,fork,reuseaddr EXEC:/usr/local/bin/ectobase-agent-restart")
    h.wait_for_file("/run/ectobase/eri/machine.sock")
    h.wait_for_file("/run/ectobase/plugins/evpn-node.sock")
    h.wait_for_open_port(7104)
    h.wait_for_open_port(7105)
    h.wait_for_open_port(7106)
    # Not wait_for_open_port: its connection would restart the agent.
    h.wait_until_succeeds("ss -ltn | grep -q ':7107 '")
    h.succeed(f"{run} --unit=fwd-machine socat TCP-LISTEN:7100,fork,reuseaddr UNIX-CONNECT:/run/ectobase/eri/machine.sock")
    h.succeed(f"{run} --unit=fwd-network socat TCP-LISTEN:7103,fork,reuseaddr UNIX-CONNECT:/run/ectobase/plugins/evpn-node.sock")
    h.wait_for_open_port(7100)
    h.wait_for_open_port(7103)
    # The hosts' ports answer rr (a host's firewall would drop them).
    for port in [7100, 7103, 7104, 7105, 7106]:
        rr.succeed(f"socat -u /dev/null TCP:{ip[h.name]}:{port},connect-timeout=5")
    rr.succeed(f"mkdir -p /run/{h.name}")
    rr.succeed(f"{run} --unit=fwd-machine-{h.name} socat UNIX-LISTEN:/run/{h.name}/machine.sock,fork TCP:{ip[h.name]}:7100")
    rr.succeed(f"{run} --unit=fwd-network-{h.name} socat UNIX-LISTEN:/run/{h.name}/network.sock,fork TCP:{ip[h.name]}:7103")
    rr.wait_for_file(f"/run/{h.name}/machine.sock")
    rr.wait_for_file(f"/run/{h.name}/network.sock")
    # Every IPv4 address of the host: no guest may reach one.
    addrs[h.name] = " ".join(h.succeed("ip -4 -o addr show scope global | awk '{print $4}' | cut -d/ -f1").split())

rr.succeed("mkdir -p /root/k8s")
for b in ["kube-apiserver", "etcd"]:
    rr.copy_from_host(f"{bindir}/k8s/{b}", f"/root/k8s/{b}")
for b in ["ectobase-apiserver", "ectobase-central.golden.yaml", "ectobase-evpn-controller", "ectobase-evpn-controller.yaml", "endtoend.test"]:
    rr.copy_from_host(f"{bindir}/{b}", f"/root/{b}")
env = (f"KUBEBUILDER_ASSETS=/root/k8s ECTOBASE_APISERVER_BINARY=/root/ectobase-apiserver ECTOBASE_CORE_CHART=/root/ectobase-central.golden.yaml "
       "ECTOBASE_E2E_CONTROLLER=/root/ectobase-evpn-controller ECTOBASE_E2E_RBAC=/root/ectobase-evpn-controller.yaml "
       f"ECTOBASE_E2E_ORIGINATOR_PASSWORD_FILE={ORIGINATOR_PW} "
       f"ECTOBASE_E2E_HOSTA={ip['hostA']} ECTOBASE_E2E_HOSTB={ip['hostB']} "
       f"ECTOBASE_E2E_HOSTA_ADDRESSES='{addrs['hostA']}' ECTOBASE_E2E_HOSTB_ADDRESSES='{addrs['hostB']}' "
       "ECTOBASE_E2E_HOSTA_MACHINE=/run/hostA/machine.sock ECTOBASE_E2E_HOSTA_NETWORK=/run/hostA/network.sock "
       "ECTOBASE_E2E_HOSTB_MACHINE=/run/hostB/machine.sock ECTOBASE_E2E_HOSTB_NETWORK=/run/hostB/network.sock "
       "PATH=/run/current-system/sw/bin")
status, out = rr.execute(f"cd /tmp && {env} /root/endtoend.test -test.v -test.count=1 -test.timeout=30m 2>&1", timeout=2100)
rr.log(f"=== endtoend.test (exit {status}) ===\n{out}")
rr.log("=== rr ===\n" + rr.execute("journalctl -u ectobase-evpn-rr --no-pager | tail -40")[1])
for h in hosts:
    h.log(f"=== {h.name} ===\n" + h.execute("journalctl -u ectobase-evpn-node -u machineruntime --no-pager | tail -80; bridge fdb show; ip -br link")[1])
    if status != 0:
        h.log(f"=== {h.name}: DHCP and ARP packets ===\n" + h.execute("journalctl -u dhcp-capture -o cat --no-pager | tail -200")[1])
assert status == 0, "endtoend.test failed"
# Nothing of the test's machines and attachments is left on either host.
for h in hosts:
    h.succeed("! systemctl list-units --all --plain --no-legend 'ectobase-vm-*' | grep .")
    h.succeed("! ip -br link | grep -E '^(ecto|br-|vx-)'")
    # The agent's nftables table went with the last VNI.
    h.succeed("! nft list table bridge ectobase-evpn")
    # No tenant packet was ever masqueraded (a NAT rule sees a flow's
    # first packet, and untracked ones not at all).
    masqueraded = h.succeed(MASQUERADED[h.name]).split()
    assert masqueraded == ["0"], f"{h.name}'s masquerade rule matched tenant packets: {masqueraded}"
