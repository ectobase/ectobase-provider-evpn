# shellcheck shell=bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The groups of hack/ci.sh in this repository: NAME WHEN MINUTES DESCRIPTION. A draft pull request
# runs those with draft. A ready one and main run those with ready too. Once a week main runs all,
# those with weekly too. After the minutes the job is stopped.
#
# vm is weekly because it is slow, and runs with the newest commit of the Cloud Hypervisor provider, so
# it can fail without a change here. Its machines are VMs, and containers on a hosted runner.
# shellcheck disable=SC2034 # hack/ci.sh reads it
groups='
lint         draft  30  linters, workflows, scripts
generated    ready  30  generated files, go.mod, go.sum and the vendor hash are current
nix          ready  45  the chart, the documentation, all packages, each image starts
govulncheck  ready  20  known vulnerabilities that the Go code calls
unit         ready  40  every Go test, with an API server, and as root of its own network namespace
kind-smoke   ready  30  the reflector and the agent in a kind cluster (Docker)
vm           weekly 60  two hosts with real guests, in VMs (/dev/kvm)
'

run_unit() {
  prepare_runner
  # A missing namespace fails the tests that need one, instead of skipping them.
  export ECTOBASE_EVPN_REQUIRE_NETNS=1
  suite -timeout 30m -- ./...
}

run_kind_smoke() { prepare_runner; make kind-smoke; }

# It builds binaries of core, at the commit of go.mod, and of the Cloud Hypervisor provider.
run_vm() {
  local version core
  version=$(go list -m -f '{{.Version}}' github.com/ectobase/ectobase)
  # Outside of the module, as go.sum has no entry for what is asked here.
  core=$(cd "$TMPDIR" && go list -m -f '{{.Origin.Hash}}' "github.com/ectobase/ectobase@$version")
  checkout ectobase "$core"
  checkout ectobase-provider-cloud-hypervisor HEAD
  make test-vm CORE_DIR="$TMPDIR/ectobase" CH_DIR="$TMPDIR/ectobase-provider-cloud-hypervisor"
}

# checkout REPOSITORY COMMIT
checkout() {
  git init -q "$TMPDIR/$1"
  git -C "$TMPDIR/$1" fetch -q --depth 1 "https://github.com/ectobase/$1" "$2"
  git -C "$TMPDIR/$1" checkout -q FETCH_HEAD
  say "$1 at $(git -C "$TMPDIR/$1" rev-parse HEAD)"
}

# On a runner of GitHub, and only there: Ubuntu lets no program without an AppArmor profile make a
# user namespace, and the kernel modules of the dataplane are not loaded. The tests with br_netfilter
# are skipped without it.
prepare_runner() {
  [ -n "${GITHUB_ACTIONS:-}" ] || return 0
  local modules=(vxlan bridge tun sch_ingress cls_bpf act_gact nf_tables nft_ct nft_meta_bridge br_netfilter)
  if [ -e /proc/sys/kernel/apparmor_restrict_unprivileged_userns ]; then
    sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0
  fi
  if ! sudo modprobe -a "${modules[@]}"; then
    sudo apt-get update
    sudo apt-get install -y "linux-modules-extra-$(uname -r)"
    sudo modprobe -a "${modules[@]}"
  fi
}
