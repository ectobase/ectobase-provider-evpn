#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-node-image.sh REF: runs the node image's init container,
# /opt/ectobase/bin/ectobase-evpn-load-modules, as the chart runs it,
# against a fake /sys/module. A module with a directory there (a dash in
# its name is an underscore) is loaded: it is skipped, and modprobe never
# sees it (the container has no /lib/modules, so modprobe would fail on
# it, as on NixOS). Only the others go to modprobe; none at all is no
# call.
#
# Every run has a /nix/store over the image's own, as node.mountNixStore
# mounts the host's: an empty one here, so the init container must not
# need the image's store paths. On a NixOS host it also resolves, loads
# (MODPROBE_OPTIONS=--dry-run) and decompresses modules through the
# host's module directory (node.modulesPath) and a store holding only the
# store paths that directory links to.
set -euo pipefail

ref=${1:?usage: hack/test-node-image.sh REF}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
sys=$tmp/sys
mkdir -p "$sys/vxlan" "$sys/bridge" "$sys/sch_ingress" "$tmp/empty-sys" "$tmp/nix/store"
bin=/opt/ectobase/bin

fail() { echo "FAIL: $*" >&2; exit 1; }
# run ENTRYPOINT ARGS...: an init-container-like run with an empty
# /nix/store over the image's (plus store_mounts), and mounts.
run() {
  local entry=$1
  shift
  docker run --rm --network none -v "$tmp/nix/store:/nix/store:ro" "${store_mounts[@]}" "${mounts[@]}" \
    --entrypoint "$entry" "$ref" "$@" 2>&1
}
store_mounts=()
mounts=(-v "$sys:/sys/module:ro")

out=$(run $bin/ectobase-evpn-load-modules vxlan bridge sch-ingress) || fail "loaded modules only: $out"
out=$(run $bin/ectobase-evpn-load-modules) || fail "no modules: $out"
if out=$(run $bin/ectobase-evpn-load-modules vxlan tun bridge); then fail "tun is not loaded and cannot be: succeeded: $out"; fi
grep -q "tun" <<<"$out" || fail "the failure does not name tun: $out"
grep -q "modprobe" <<<"$out" || fail "tun did not reach modprobe: $out"
if grep -q "vxlan\|bridge" <<<"$out"; then fail "modprobe got loaded modules: $out"; fi
out=$(run $bin/kmod --version) || fail "kmod --version: $out"
{ grep -q "+ZSTD" <<<"$out" && grep -q "+XZ" <<<"$out"; } || fail "kmod lacks ZSTD or XZ: $out"
echo "ok load-modules (fake /sys/module, no image store)"

nixos=/run/booted-system/kernel-modules/lib/modules
if [ -d "$nixos" ]; then
  # The store paths the module directory links to, and nothing else.
  mapfile -t paths < <(find -L "$nixos" -maxdepth 3 -print0 | xargs -0 readlink -f |
    grep -o '^/nix/store/[^/]*' | sort -u)
  [ "${#paths[@]}" -gt 0 ] || fail "NixOS: $nixos links into no store path"
  # Their mount points: the store is read-only.
  for p in "${paths[@]}"; do mkdir "$tmp$p" && store_mounts+=(-v "$p:$p:ro"); done
  mounts=(-v "$nixos:/lib/modules:ro" -v "$tmp/empty-sys:/sys/module:ro")
  out=$(run $bin/modprobe --show-depends vxlan) || fail "NixOS: modprobe --show-depends vxlan: $out"
  grep -q "udp_tunnel" <<<"$out" || fail "NixOS: modprobe --show-depends vxlan names no udp_tunnel: $out"
  out=$(run $bin/modinfo -F name vxlan) || fail "NixOS: modinfo vxlan (decompression): $out"
  [ "$out" = vxlan ] || fail "NixOS: modinfo -F name vxlan: $out"
  mounts+=(-e "MODPROBE_OPTIONS=--dry-run --verbose")
  out=$(run $bin/ectobase-evpn-load-modules vxlan sch-ingress) || fail "NixOS: load-modules --dry-run: $out"
  { grep -q "insmod .*vxlan.ko" <<<"$out" && grep -q "insmod .*sch_ingress.ko" <<<"$out"; } ||
    fail "NixOS: load-modules --dry-run did not load vxlan and sch_ingress: $out"
  echo "ok load-modules through the NixOS module directory (${#paths[@]} store paths only)"
fi
