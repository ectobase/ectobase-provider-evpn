#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/kind-smoke.sh: installs the chart's reflector and agent (the
# controller needs core's central: it is off) into a new kind cluster with
# the images make images loaded, and checks that
# - both pods start: the agent with NET_ADMIN and NET_RAW only, seccomp
#   RuntimeDefault and the host's /proc/sys/net at /host/proc/sys/net; the
#   init container skips the modules the host has loaded;
# - the agent's BGP session to the reflector comes up with the generated
#   passwords (TCP-MD5);
# - an Attach through the agent's socket makes the tap, bridge and VXLAN
#   device with their sysctls (test/kindsmoke, run on the node);
# - helm upgrade keeps the generated passwords (lookup).
# The cluster (KIND_CLUSTER, default evpn-smoke) is deleted at the end.
set -euo pipefail

cluster=${KIND_CLUSTER:-evpn-smoke}
chart=deploy/helm/ectobase-provider-evpn
ns=ectobase-evpn-system
tag=$(nix eval --raw .#image-ectobase-evpn-node.imageTag)
tmp=$(mktemp -d)
export KUBECONFIG=$tmp/kubeconfig
cleanup() { kind delete cluster --name "$cluster" >/dev/null 2>&1 || true; rm -rf "$tmp"; }
trap cleanup EXIT
fail() { echo "FAIL: $*" >&2; kubectl -n "$ns" get pods -o wide >&2 || true; exit 1; }

kind create cluster --name "$cluster" --image kindest/node:v1.33.12 --wait 120s
# A single node: kind leaves it untainted; if not, untaint it.
kubectl taint nodes --all node-role.kubernetes.io/control-plane- >/dev/null 2>&1 || true
for i in node rr; do kind load docker-image --name "$cluster" "ghcr.io/ectobase/ectobase-evpn-$i:$tag"; done
nodeName=$cluster-control-plane
ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$nodeName")

# The reflector and the agent share the node: another router id for the
# reflector (BGP refuses a peer with its own).
values=(--namespace "$ns" --set image.tag="$tag" --set controller.enabled=false
  --set "rr.flags.clients={$ip/32}" --set "rr.flags.originator={192.0.2.10}" --set rr.flags.deferral-time=1
  --set rr.flags.router-id=10.255.255.1
  --set "node.flags.rr={$ip}")
helm install evpn "$chart" --create-namespace "${values[@]}" --wait --timeout 3m || fail "helm install"
echo "ok installed: the reflector and the agent run"

for i in $(seq 60); do
  kubectl -n "$ns" logs ds/evpn-node -c node | grep -q "Peer Up" && break
  [ "$i" = 60 ] && fail "the agent's session to the reflector: $(kubectl -n "$ns" logs ds/evpn-node -c node | tail -20)"
  sleep 2
done
echo "ok the agent's BGP session is up (TCP-MD5)"

secret() { kubectl -n "$ns" get secret "evpn-bgp-$1" -o jsonpath='{.data.password}'; }
before="$(secret clients) $(secret originators)"

CGO_ENABLED=0 go test -c -tags kindsmoke -o "$tmp/kindsmoke.test" ./test/kindsmoke
docker cp "$tmp/kindsmoke.test" "$nodeName:/kindsmoke.test"
docker exec -e ECTOBASE_SMOKE_ENDPOINT=unix:///run/ectobase/plugins/evpn-node.sock -e ECTOBASE_SMOKE_VTEP="$ip" \
  "$nodeName" /kindsmoke.test -test.v || fail "attach through the agent"
echo "ok an Attach through the agent made its devices and sysctls"

helm upgrade evpn "$chart" "${values[@]}" --wait --timeout 3m || fail "helm upgrade"
after="$(secret clients) $(secret originators)"
[ "$before" = "$after" ] || fail "helm upgrade changed the generated passwords"
echo "ok helm upgrade kept the generated passwords"
