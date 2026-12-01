export GOTOOLCHAIN := auto

.PHONY: test race vet lint build provider e2e

test:                       ## unit tests (the Linode API is faked)
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./... && GOOS=linux go vet ./... && GOOS=linux go vet -tags e2e ./...

# core's pinned linter and its rules (core's make lint builds it into core/bin), from the workspace
GOLANGCI ?= ../core/bin/golangci-lint
LINTCONF ?= ../core/.golangci.yml

lint:                       ## this OS, Linux, and the e2e tests
	$(GOLANGCI) run --config $(LINTCONF) ./... && GOOS=linux $(GOLANGCI) run --config $(LINTCONF) ./... && GOOS=linux $(GOLANGCI) run --config $(LINTCONF) --build-tags e2e ./test/e2e/

ARCHES := amd64 arm64

build:                      ## the provider's one binary (both sides) for Linux, per CPU: bin/kevaso-provider-linode-linux-ARCH
	@for a in $(ARCHES); do \
		echo "bin/kevaso-provider-linode-linux-$$a"; \
		CGO_ENABLED=0 GOOS=linux GOARCH=$$a go build -trimpath -o bin/kevaso-provider-linode-linux-$$a ./cmd/kevaso-provider-linode || exit 1; \
	done

SHA256 := $(shell command -v sha256sum >/dev/null 2>&1 && echo sha256sum || echo shasum -a 256)

provider: build             ## bin/provider.yaml: provider.yaml filled in with BASE_URL (where bin/'s binaries are served) and their sha256s
	@test -n "$(BASE_URL)" || { echo "set BASE_URL to where the binaries are served: make provider BASE_URL=https://HOST/PATH"; exit 1; }
	sed -e 's|BASE_URL|$(patsubst %/,%,$(BASE_URL))|g' \
		-e "s|SHA256_AMD64|$$($(SHA256) bin/kevaso-provider-linode-linux-amd64 | cut -c1-64)|g" \
		-e "s|SHA256_ARM64|$$($(SHA256) bin/kevaso-provider-linode-linux-arm64 | cut -c1-64)|g" \
		provider.yaml > bin/provider.yaml
	@echo bin/provider.yaml

e2e:                        ## on real Linodes: costs money; needs KEVASO_LINODE_TOKEN_FILE and ../go.work (core's make workspace)
	@test -n "$$KEVASO_LINODE_TOKEN_FILE" || { echo "set KEVASO_LINODE_TOKEN_FILE to a file holding a Linode API token"; exit 1; }
	go test -tags e2e -count=1 -v -timeout 75m ./test/e2e/
