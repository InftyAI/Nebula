# Every build gets its own tag, so `make deploy` changes the image field and rolls out, and a node's
# cached copy (IfNotPresent, the default for a non-latest tag) can never be a stale build.
# An uncommitted tree adds a hash of the files themselves, written to a throwaway index so the real
# one is untouched: the same files give the same tag across separate make runs, any edit a new one.
GIT_COMMIT := $(shell git rev-parse --short HEAD)
GIT_TREE := $(shell idx=$$(mktemp -u) && cd $(CURDIR)/../.. && GIT_INDEX_FILE=$$idx git add -A >/dev/null 2>&1 \
  && GIT_INDEX_FILE=$$idx git write-tree; rm -f $$idx)
GIT_DIRTY := $(if $(filter $(GIT_TREE),$(shell git rev-parse HEAD^{tree})),,-$(shell echo $(GIT_TREE) | cut -c1-7))
TAG ?= dev-$(GIT_COMMIT)$(GIT_DIRTY)
IMG ?= inftyai/nebula-dashboard:$(TAG)

CONTAINER_TOOL ?= docker

# See components/logship/Makefile for why both platforms, and why one shared builder.
PLATFORMS ?= linux/amd64,linux/arm64
BUILDX_BUILDER ?= nebula-builder

ROOT := ../..
LOCALBIN ?= $(abspath $(ROOT)/bin)
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

# Prometheus `make run` charts from; empty runs the live views only.
PROMETHEUS_URL ?=

SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

.PHONY: image
image: ## Print the image tag this tree builds and deploys.
	@echo $(IMG)

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

# Go only, on purpose: CI runs this without Node, and the embedded frontend is a placeholder
# until `make web` (see internal/web).
.PHONY: test
test: fmt vet ## Run tests.
	go test ./... -coverprofile cover.out

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter.
	$(GOLANGCI_LINT) run --config $(abspath $(ROOT)/.golangci.yml)

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes.
	$(GOLANGCI_LINT) run --config $(abspath $(ROOT)/.golangci.yml) --fix

.PHONY: web
web: ## Build the frontend into internal/web/dist, where the binary embeds it from.
	cd web && npm ci && npm run build

.PHONY: web-dev
web-dev: ## Serve the frontend with hot reload, proxying /api to `make run`.
	cd web && npm run dev

##@ Build

.PHONY: build
build: web fmt vet ## Build the dashboard binary, frontend included.
	mkdir -p bin
	go build -o bin/dashboard ./cmd

.PHONY: run
run: fmt vet ## Run against your current kubectl context on :8080.
	go run ./cmd $(if $(PROMETHEUS_URL),--prometheus-url=$(PROMETHEUS_URL))

.PHONY: buildx-builder
buildx-builder:
	@$(CONTAINER_TOOL) buildx inspect $(BUILDX_BUILDER) >/dev/null 2>&1 \
	  || $(CONTAINER_TOOL) buildx create --name $(BUILDX_BUILDER) --driver docker-container >/dev/null

.PHONY: docker-build
docker-build: buildx-builder ## Build for this machine, into the local image store. Context is the repo root; see the Dockerfile.
	$(CONTAINER_TOOL) buildx build --builder $(BUILDX_BUILDER) --load \
	  -f Dockerfile -t ${IMG} $(ROOT)

.PHONY: docker-push
docker-push: buildx-builder ## Build every platform in PLATFORMS and push them as one tag.
	$(CONTAINER_TOOL) buildx build --builder $(BUILDX_BUILDER) --push \
	  --platform $(PLATFORMS) -f Dockerfile -t ${IMG} $(ROOT)

##@ Deployment

.PHONY: deploy
deploy: ## Install into nebula-system. Reach it with `make port-forward`.
	kubectl kustomize config | sed 's#inftyai/nebula-dashboard:latest#$(IMG)#' | kubectl apply -f -

.PHONY: undeploy
undeploy: ## Remove the dashboard and its RBAC.
	kubectl kustomize config | kubectl delete --ignore-not-found -f -

.PHONY: port-forward
port-forward: ## Open the deployed dashboard on http://localhost:8080.
	kubectl -n nebula-system port-forward svc/nebula-dashboard 8080:80

##@ Dependencies

.PHONY: golangci-lint
golangci-lint: ## Install golangci-lint into the root's bin/ if necessary.
	$(MAKE) -C $(ROOT) golangci-lint
