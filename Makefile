# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0

GO ?= go
LOCALBIN := $(CURDIR)/bin
TEST_TIMEOUT ?= 30m
ENVTEST_K8S_VERSION ?= 1.33.0
# The sibling checkouts make test-vm builds binaries of.
CORE_DIR ?= $(CURDIR)/../ectobase
CH_DIR ?= $(CURDIR)/../ectobase-provider-cloud-hypervisor

.PHONY: all
all: build

.PHONY: build
build: ## Build every package
	$(GO) build ./...

.PHONY: binaries
binaries: ## Build the binaries into bin/
	$(GO) build -o $(LOCALBIN)/ ./cmd/...

CHART := deploy/helm/ectobase-provider-evpn

.PHONY: generate
generate: ## Generate the CRDs (config/crd/bases, copied into the chart's crds/) and the deepcopy functions
	$(GO) tool controller-gen object:headerFile=hack/boilerplate.go.txt paths=./api/... crd:crdVersions=v1 output:crd:dir=config/crd/bases
	mkdir -p $(CHART)/crds && rm -f $(CHART)/crds/*.yaml && cp config/crd/bases/*.yaml $(CHART)/crds/

.PHONY: rbac
rbac: ## Render deploy/rbac/ectobase-evpn-controller.yaml from the chart
	hack/render-rbac.sh > deploy/rbac/ectobase-evpn-controller.yaml

.PHONY: docs-reference
docs-reference: ## Write the flags of each command to docs/reference, for the site
	hack/docs-reference.sh

.PHONY: generated
generated: generate rbac docs-reference tidy vendor-hash ## Bring every generated file up to date (CI checks it)

.PHONY: ci
ci: ## Run a group of CI, GROUP=NAME, or list the groups
	hack/ci.sh $(if $(GROUP),run $(GROUP),list)

.PHONY: fmt
fmt: ## Format the sources
	golangci-lint fmt ./...

.PHONY: vet
vet: ## Run go vet
	$(GO) vet ./...
	if [ -d test/endtoend ]; then $(GO) vet -tags e2e ./test/endtoend/; fi
	$(GO) vet -tags kindsmoke ./test/kindsmoke/

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run ./...
	if [ -d test/endtoend ]; then golangci-lint run --build-tags e2e ./test/endtoend/; fi
	golangci-lint run --build-tags kindsmoke ./test/kindsmoke/

.PHONY: tidy
tidy: ## Tidy go.mod (never prompts for git credentials)
	GOWORK=off GIT_TERMINAL_PROMPT=0 $(GO) mod tidy

.PHONY: envtest-assets
envtest-assets: ## Download envtest's kube-apiserver and etcd into bin/k8s and print their directory
	@$(GO) tool setup-envtest use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path

.PHONY: test
test: ## Run every test, rootless: namespaced ones under unshare (failing where it is missing), envtest ones with its binaries
	ECTOBASE_EVPN_REQUIRE_NETNS=1 KUBEBUILDER_ASSETS="$$($(MAKE) -s envtest-assets)" $(GO) test -timeout $(TEST_TIMEOUT) ./... $(testargs)

# The NixOS VM test (nix/vmtest): binaries built here, in the dev shell
# (this repo's, core's ectobase-apiserver, provider-cloud-hypervisor's
# daemons, envtest's kube-apiserver and etcd), run as root in VMs that
# share this host's /nix/store, with the example units (deploy/systemd)
# and the controller's RBAC (deploy/rbac). The driver keeps its VLAN's
# switch and the VMs' state in XDG_RUNTIME_DIR: a private, short one per
# run, removed when it ends (concurrent runs sharing one hang at "start all
# VLans").
VMTEST_BIN ?= $(CURDIR)/bin/vmtest
# Recursive: evaluated only by the recipes that use it.
SYSTEM = $(shell nix eval --raw --impure --expr builtins.currentSystem 2>/dev/null)
# What the machines of this test are: vms, or containers. A container is root on the kernel of this
# machine and leaves modules, devices and files there: only a runner that GitHub throws away may have
# them (machines_in_containers in hack/ci-groups.sh).
VMTEST_HOSTS ?= vms
vmtest_refuse = $(error VMTEST_HOSTS=containers is for the runners of GitHub only)
vmtest_containers = $(if $(filter github-hosted,$(RUNNER_ENVIRONMENT)),.inContainers,$(vmtest_refuse))
vmtest_kind = $(if $(filter containers,$(VMTEST_HOSTS)),$(vmtest_containers))
vmtest_as = $(if $(vmtest_kind),sudo env)
# What containers leave belongs to root, and goes with the runner.
vmtest_state = $(if $(vmtest_kind),$$(mktemp -d /tmp/vmt.XXXX),$$rt)

.PHONY: test-vm
test-vm: ## Run the end-to-end test with cloud-hypervisor in NixOS VMs (needs /dev/kvm, no root)
	rm -rf $(VMTEST_BIN) && mkdir -p $(VMTEST_BIN)/k8s
	$(GO) test -c -tags e2e -o $(VMTEST_BIN)/endtoend.test ./test/endtoend
	$(GO) build -o $(VMTEST_BIN)/ ./cmd/ectobase-evpn-node ./cmd/ectobase-evpn-rr ./cmd/ectobase-evpn-controller
	$(GO) -C $(CORE_DIR) build -o $(VMTEST_BIN)/ ./cmd/ectobase-apiserver
	$(GO) -C $(CH_DIR) build -o $(VMTEST_BIN)/ ./cmd/ectobase-ch-machineruntime ./cmd/ectobase-ch-relay
	cp deploy/systemd/ectobase-evpn-node.service deploy/systemd/ectobase-evpn-rr.service deploy/rbac/ectobase-evpn-controller.yaml $(VMTEST_BIN)/
	cp $(CORE_DIR)/deploy/helm/testdata/ectobase-central.golden.yaml $(VMTEST_BIN)/
	assets="$$($(MAKE) -s envtest-assets)" && cp "$$assets/kube-apiserver" "$$assets/etcd" $(VMTEST_BIN)/k8s/
	rt="$$(mktemp -d /tmp/vmt.XXXX)" && trap 'rm -rf "$$rt"' EXIT && \
		driver="$$(nix build --no-link --print-out-paths .#checks.$(SYSTEM).vm-e2e$(vmtest_kind).driver)" && \
		cd $(VMTEST_BIN) && $(vmtest_as) XDG_RUNTIME_DIR="$(vmtest_state)" ECTOBASE_VMTEST_BIN=$(VMTEST_BIN) \
		"$$driver/bin/nixos-test-driver"

# The package whose vendor directory nix/vendor-hash pins.
VENDOR_PACKAGE := ectobase-provider-evpn
# The images (flake outputs image-<name>): ghcr.io/ectobase/<name>:<revision>.
IMAGES := ectobase-evpn-controller ectobase-evpn-node ectobase-evpn-rr

.PHONY: vendor-hash
vendor-hash: ## Set nix/vendor-hash to the Go modules of go.mod and go.sum (after every change of them)
	hack/update-vendor-hash.sh $(VENDOR_PACKAGE)

.PHONY: images
images: ## Build every image with Nix and load it into Docker
	@set -e; for i in $(IMAGES); do docker load -i "$$(nix build --no-link --print-out-paths .#image-$$i)"; done

.PHONY: test-images
test-images: images ## Run each image's binary with --help, and the node image's module loading (hack/test-node-image.sh)
	@set -e; for i in $(IMAGES); do \
		ref="ghcr.io/ectobase/$$i:$$(nix eval --raw .#image-$$i.imageTag)"; \
		out="$$(docker run --rm "$$ref" --help 2>&1)" || { echo "$$ref --help failed: $$out"; exit 1; }; \
		test -n "$$out" || { echo "$$ref --help printed nothing"; exit 1; }; \
		echo "ok $$ref"; \
	done
	hack/test-node-image.sh "ghcr.io/ectobase/ectobase-evpn-node:$$(nix eval --raw .#image-ectobase-evpn-node.imageTag)"

.PHONY: push-images
push-images: images ## Push every image to ghcr.io (for CI; needs a login)
	@set -e; for i in $(IMAGES); do docker push "ghcr.io/ectobase/$$i:$$(nix eval --raw .#image-$$i.imageTag)"; done

.PHONY: test-chart
test-chart: ## Lint, render and validate the chart (kubeconform, Kubernetes 1.33), compare its golden file, and check its CRDs and deploy/rbac are current
	SKIP_DEFAULTS=1 hack/test-chart.sh $(CHART) ectobase-evpn-system e2e
	diff -r config/crd/bases $(CHART)/crds
	hack/render-rbac.sh | diff -u deploy/rbac/ectobase-evpn-controller.yaml -

.PHONY: chart-golden
chart-golden: ## Rewrite the chart's golden file (deploy/helm/testdata) from its render
	SKIP_DEFAULTS=1 UPDATE_GOLDEN=1 hack/test-chart.sh $(CHART) ectobase-evpn-system e2e

.PHONY: kind-smoke
kind-smoke: images ## Install the reflector and the agent into a new kind cluster and check them (deletes it again; hack/kind-smoke.sh)
	hack/kind-smoke.sh

# The sibling checkouts make dev-workspace puts into ../go.work. Add
# apiserver-kit to work on it too (its checkout is the v0.6.0-based fork).
WORKSPACE_MODULES ?= ectobase ectobase/eri ectobase-provider-ceph ectobase-provider-cloud-hypervisor ectobase-provider-evpn

.PHONY: dev-workspace
dev-workspace: ## Write ../go.work using the sibling checkouts, for local multi-repo work (untracked; GOWORK=off ignores it)
	hack/dev-workspace.sh $(WORKSPACE_MODULES)

.PHONY: bump-core
bump-core: ## Require core and its ERI module at REV, a pushed core commit: go.mod, go.sum, flake.nix, flake.lock and nix/vendor-hash
	@test -n "$(REV)" || { echo "usage: make bump-core REV=<core commit>"; exit 2; }
	hack/bump-core.sh $(REV) $(VENDOR_PACKAGE)
