# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The NixOS VM harness: a central node ("rr": the route reflector, and the
# end-to-end test with central in-process) and hypervisor hosts ("hostA",
# "hostB": cloud-hypervisor, provider-cloud-hypervisor's MachineRuntime and
# this repo's agent) on one VLAN (eth1, 192.168.1.0/24), after
# provider-cloud-hypervisor's nix/vmtest. The developer's host needs
# /dev/kvm only: nested KVM runs the guests.
#
# mkTest { name; testScript; } returns pkgs.testers.runNixOSTest's result;
# its `.driver`, run outside the Nix sandbox (make test-vm), lets
# copy_from_host hand the VMs the binaries built in the dev shell: the VMs
# share the host's /nix/store.
{ pkgs, testGuest }:
let
  common = {
    networking.firewall.enable = false;
    virtualisation.cores = 2;
    documentation.enable = false;
  };
  # Modules, not attribute sets merged with //: a node's own `networking`
  # would replace common's whole, firewall setting included.
  hostNode = { ... }: {
    imports = [ common ];
    virtualisation.memorySize = 3072;
    virtualisation.diskSize = 2048;
    # Nested KVM for cloud-hypervisor; the agent's VXLAN devices, bridges
    # and taps; its guards and host drop (tc clsact, cls_bpf, gact); its
    # nftables table (nf_tables, nft_ct, nft_meta_bridge). The agent loads
    # them itself as root; loaded here, a missing one fails the boot rather
    # than an Attach. br_netfilter with bridge-nf-call-iptables 1 makes the
    # hosts Kubernetes nodes as far as bridged frames go: every bridge's
    # IPv4 frames pass the host's iptables (e2e.py adds a masquerade rule).
    boot.kernelModules = [ "kvm-amd" "kvm-intel" "vxlan" "bridge" "tun" "sch_ingress" "cls_bpf" "act_gact" "nf_tables" "nft_ct" "nft_meta_bridge" "br_netfilter" ];
    boot.kernel.sysctl."net.bridge.bridge-nf-call-iptables" = 1;
    # The agent's devices are no business of the host's DHCP client.
    networking.dhcpcd.denyInterfaces = [ "ecto*" "br-*" "vx-*" ];
    environment.systemPackages = with pkgs; [ cloud-hypervisor socat tcpdump curl iproute2 jq openssl dosfstools mtools util-linux kmod iptables nftables ];
    environment.variables = {
      ECTOBASE_CH_FIRMWARE = pkgs.OVMF-cloud-hypervisor.firmware;
      ECTOBASE_EVPN_TEST_GUEST = "${testGuest}";
    };
  };
  rrNode = { ... }: {
    imports = [ common ];
    virtualisation.memorySize = 3072;
    virtualisation.diskSize = 4096;
    environment.systemPackages = with pkgs; [ socat iproute2 openssl ];
    environment.variables.ECTOBASE_EVPN_TEST_GUEST = "${testGuest}";
  };
in
{
  mkTest = { name, testScript }:
    pkgs.testers.runNixOSTest {
      inherit name;
      nodes = { rr = rrNode; hostA = hostNode; hostB = hostNode; };
      testScript = builtins.readFile ./prelude.py + "\n" + testScript;
    };
}
