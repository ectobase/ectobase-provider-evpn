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
	GIT_TERMINAL_PROMPT=0 $(GO) mod tidy

.PHONY: envtest-assets
envtest-assets: ## Download envtest's kube-apiserver and etcd into bin/k8s and print their directory
	@$(GO) tool setup-envtest use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path

.PHONY: test
test: ## Run every test, rootless: namespaced ones under unshare (failing where it is missing), envtest ones with its binaries
	ECTOBASE_EVPN_REQUIRE_NETNS=1 KUBEBUILDER_ASSETS="$$($(MAKE) -s envtest-assets)" $(GO) test -timeout $(TEST_TIMEOUT) ./... $(testargs)
