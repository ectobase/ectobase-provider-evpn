# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The machines of the end-to-end test: a central node ("rr": the route reflector, and the test with
# central in-process) and hypervisor hosts ("hostA", "hostB": cloud-hypervisor, provider-cloud-hypervisor's
# MachineRuntime and this repo's agent) on one network (eth1, 192.168.1.0/24). What a test is, and how it
# runs, is core's (lib.vmtest, https://ectobase.dev/contribute/vm-tests/).
{ pkgs, vmtest, testGuest }:
let
  hostNode = {
    virtualisation.memorySize = 3072;
    virtualisation.diskSize = 2048;
    # The agent's VXLAN devices, bridges and taps; its guards and host drop (tc clsact, cls_bpf, gact);
    # its nftables table (nf_tables, nft_ct, nft_meta_bridge). The agent loads them itself as root;
    # loaded here, a missing one shows at once. br_netfilter with bridge-nf-call-iptables 1 makes the hosts
    # Kubernetes nodes as far as bridged frames go: every bridge's IPv4 frames pass the host's iptables
    # (e2e.py adds a masquerade rule).
    boot.kernelModules = [ "vxlan" "bridge" "tun" "sch_ingress" "cls_bpf" "act_gact" "nf_tables" "nft_ct" "nft_meta_bridge" "br_netfilter" ];
    boot.kernel.sysctl."net.bridge.bridge-nf-call-iptables" = 1;
    # The agent's devices are no business of the host's DHCP client.
    networking.dhcpcd.denyInterfaces = [ "ecto*" "br-*" "vx-*" ];
    environment.systemPackages = with pkgs; [ cloud-hypervisor socat tcpdump curl iproute2 jq openssl dosfstools mtools util-linux kmod iptables nftables ];
    environment.variables = {
      ECTOBASE_CH_FIRMWARE = pkgs.OVMF-cloud-hypervisor.firmware;
      ECTOBASE_EVPN_TEST_GUEST = "${testGuest}";
    };
  };
  rrNode = {
    virtualisation.memorySize = 3072;
    virtualisation.diskSize = 4096;
    environment.systemPackages = with pkgs; [ socat iproute2 openssl ];
    environment.variables.ECTOBASE_EVPN_TEST_GUEST = "${testGuest}";
  };
in
vmtest.mkTest {
  inherit pkgs;
  name = "e2e";
  machines = { rr = rrNode; hostA = hostNode; hostB = hostNode; };
  testScript = builtins.readFile ./prelude.py + "\n" + builtins.readFile ./e2e.py;
}
