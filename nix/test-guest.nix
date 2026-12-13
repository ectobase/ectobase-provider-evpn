# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The end-to-end test's guest: a UEFI-bootable raw disk (GPT, one ESP with a
# unified kernel image), from provider-cloud-hypervisor's nix/test-guest.nix
# (a flake cannot take the sibling checkout as an input) without its counter
# workload. Its initramfs init reports on the serial port:
#   ECTOBASE-GUEST-UP            the init started
# and leaves a root shell on ttyS0, whose busybox has udhcpc (af_packet
# loaded: it uses a packet socket), ip, ping, nc, xxd, httpd and wget.
# /ectobase-dhcp is udhcpc's script: it configures eth0 with the lease, its
# MTU option included, and prints
#   ECTOBASE-DHCP <ip>/<prefix> mtu <mtu> server <server identifier>
# when bound, and
#   ECTOBASE-DHCP-RENEW <ip>/<prefix> mtu <mtu> server <server identifier>
# when a lease is renewed (or rebound), without touching an unchanged
# address. The guest is IPv4 only: the fabric's guard drops IPv6.
# The disk is 64 MiB and boots read-only.
{ runCommand, linuxPackages, makeModulesClosure, makeInitrd, pkgsStatic, writeScript, systemdUkify, util-linux, mtools, dosfstools }:
let
  kernel = linuxPackages.kernel;
  modules = makeModulesClosure {
    kernel = kernel.modules;
    firmware = kernel.modules;
    allowMissing = true;
    rootModules = [ "virtio_pci" "virtio_blk" "virtio_net" "af_packet" ];
  };
  busybox = pkgsStatic.busybox;
  dhcpScript = writeScript "ectobase-dhcp" ''
    #!/bin/sh
    # udhcpc's script: $1 is the event; ip, mask (prefix length), mtu and
    # serverid come from the lease.
    case $1 in
      deconfig) ip addr flush dev "$interface"; ip link set "$interface" up ;;
      bound)
        ip addr flush dev "$interface"
        ip addr add "$ip/$mask" dev "$interface"
        [ -n "$mtu" ] && ip link set "$interface" mtu "$mtu"
        echo "ECTOBASE-DHCP $ip/$mask mtu ''${mtu:-none} server ''${serverid:-none}" ;;
      renew)
        ip -4 -o addr show dev "$interface" | grep -q " $ip/$mask " || {
          ip addr flush dev "$interface"
          ip addr add "$ip/$mask" dev "$interface"
        }
        [ -n "$mtu" ] && ip link set "$interface" mtu "$mtu"
        echo "ECTOBASE-DHCP-RENEW $ip/$mask mtu ''${mtu:-none} server ''${serverid:-none}" ;;
    esac
  '';
  init = writeScript "init" ''
    #!/bin/sh
    export PATH=/bin
    mount -t proc proc /proc
    mount -t sysfs sys /sys
    mount -t devtmpfs dev /dev
    mkdir -p /tmp /www
    for m in virtio_pci virtio_blk virtio_net af_packet; do modprobe $m; done
    # IPv4 only: the fabric's guard drops anything else.
    echo 1 > /proc/sys/net/ipv6/conf/all/disable_ipv6 2>/dev/null
    echo 1 > /proc/sys/net/ipv6/conf/default/disable_ipv6 2>/dev/null
    ip link set lo up
    exec >/dev/ttyS0 2>&1 </dev/ttyS0
    echo ECTOBASE-GUEST-UP
    while :; do sh; done
  '';
  initrd = makeInitrd {
    contents = [
      { object = init; symlink = "/init"; }
      { object = "${busybox}/bin"; symlink = "/bin"; }
      { object = "${modules}/lib"; symlink = "/lib"; }
      { object = dhcpScript; symlink = "/ectobase-dhcp"; }
    ];
  };
in
runCommand "ectobase-evpn-test-guest" { nativeBuildInputs = [ systemdUkify util-linux mtools dosfstools ]; } ''
  ukify build --linux=${kernel}/bzImage --initrd=${initrd}/initrd \
    --cmdline="console=ttyS0 quiet" --os-release="NAME=ectobase-evpn-test-guest" --output=uki.efi
  truncate -s 64M disk.raw
  echo 'label: gpt
  start=1MiB, size=62MiB, type=C12A7328-F81F-11D2-BA4B-00A0C93EC93B, name=ESP' | sfdisk disk.raw
  mkfs.vfat -C esp.img $(( 62 * 1024 ))
  mmd -i esp.img ::/EFI ::/EFI/BOOT
  mcopy -i esp.img uki.efi ::/EFI/BOOT/BOOTX64.EFI
  dd if=esp.img of=disk.raw bs=1M seek=1 conv=notrunc
  mkdir -p $out
  cp disk.raw $out/disk.raw
''
