#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-node-image.sh REF: runs the node image's init container script,
# ectobase-evpn-load-modules, against a fake /sys/module. A module with a
# directory there (a dash in its name is an underscore) is loaded: it is
# skipped, and modprobe never sees it (the container has no /lib/modules,
# so modprobe would fail on it, as on NixOS). Only the others go to
# modprobe; none at all is no call. On a NixOS host it also resolves a
# module through the host's module directory and /nix/store, mounted as
# the chart mounts them (node.modulesPath, node.mountNixStore).
set -euo pipefail

ref=${1:?usage: hack/test-node-image.sh REF}
sys=$(mktemp -d)
trap 'rm -rf "$sys"' EXIT
mkdir "$sys/vxlan" "$sys/bridge" "$sys/sch_ingress"

run() { docker run --rm --entrypoint ectobase-evpn-load-modules -v "$sys:/sys/module:ro" "$ref" "$@" 2>&1; }
fail() { echo "FAIL: $*" >&2; exit 1; }

out=$(run vxlan bridge sch-ingress) || fail "loaded modules only: $out"
out=$(run) || fail "no modules: $out"
if out=$(run vxlan tun bridge); then fail "tun is not loaded and cannot be: succeeded: $out"; fi
grep -q "tun" <<<"$out" || fail "the failure does not name tun: $out"
if grep -q "vxlan\|bridge" <<<"$out"; then fail "modprobe got loaded modules: $out"; fi
echo "ok load-modules (fake /sys/module)"

if [ -d /run/booted-system/kernel-modules/lib/modules ]; then
  out=$(docker run --rm --entrypoint modprobe \
    -v /run/booted-system/kernel-modules/lib/modules:/lib/modules:ro -v /nix/store:/nix/store:ro \
    "$ref" --show-depends vxlan 2>&1) || fail "NixOS: modprobe --show-depends vxlan: $out"
  grep -q "vxlan" <<<"$out" || fail "NixOS: modprobe --show-depends vxlan: $out"
  echo "ok modprobe through the NixOS module directory"
fi
