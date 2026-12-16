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

.PHONY: generate
generate: ## Generate the CRDs (config/crd/bases) and the deepcopy functions
	$(GO) tool controller-gen object:headerFile=hack/boilerplate.go.txt paths=./api/... crd:crdVersions=v1 output:crd:dir=config/crd/bases

.PHONY: fmt
fmt: ## Format the sources
	golangci-lint fmt ./...

.PHONY: vet
vet: ## Run go vet
	$(GO) vet ./...
	if [ -d test/endtoend ]; then $(GO) vet -tags e2e ./test/endtoend/; fi

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run ./...
	if [ -d test/endtoend ]; then golangci-lint run --build-tags e2e ./test/endtoend/; fi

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

.PHONY: test-vm
test-vm: ## Run the end-to-end test with cloud-hypervisor in NixOS VMs (needs /dev/kvm, no root)
	rm -rf $(VMTEST_BIN) && mkdir -p $(VMTEST_BIN)/k8s
	$(GO) test -c -tags e2e -o $(VMTEST_BIN)/endtoend.test ./test/endtoend
	$(GO) build -o $(VMTEST_BIN)/ ./cmd/ectobase-evpn-node ./cmd/ectobase-evpn-rr ./cmd/ectobase-evpn-controller
	$(GO) -C $(CORE_DIR) build -o $(VMTEST_BIN)/ ./cmd/ectobase-apiserver
	$(GO) -C $(CH_DIR) build -o $(VMTEST_BIN)/ ./cmd/ectobase-ch-machineruntime ./cmd/ectobase-ch-relay
	cp deploy/systemd/ectobase-evpn-node.service deploy/systemd/ectobase-evpn-rr.service deploy/rbac/ectobase-evpn-controller.yaml $(VMTEST_BIN)/
	assets="$$($(MAKE) -s envtest-assets)" && cp "$$assets/kube-apiserver" "$$assets/etcd" $(VMTEST_BIN)/k8s/
	rt="$$(mktemp -d /tmp/vmt.XXXX)" && trap 'rm -rf "$$rt"' EXIT && \
		driver="$$(nix build --no-link --print-out-paths .#checks.$(SYSTEM).vm-e2e.driver)" && \
		cd $(VMTEST_BIN) && XDG_RUNTIME_DIR="$$rt" ECTOBASE_VMTEST_BIN=$(VMTEST_BIN) \
		"$$driver/bin/nixos-test-driver"
