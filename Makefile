export GOTOOLCHAIN := auto
export GOWORK := off

.PHONY: test race vet lint build provider.yaml e2e

BIN := kevaso-provider-juicefs
ARCHES := amd64 arm64

test:                       ## unit tests (juicefs is faked: no bucket, no database)
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./... && GOOS=linux go vet ./... && GOOS=linux go vet -tags e2e ./test/e2e/

# core's pinned linter and its rules (core's make lint builds it into core/bin)
GOLANGCI ?= ../core/bin/golangci-lint
LINTCONF ?= ../core/.golangci.yml

lint:                       ## this OS, Linux, and the e2e tests
	$(GOLANGCI) run --config $(LINTCONF) ./... && GOOS=linux $(GOLANGCI) run --config $(LINTCONF) ./... && GOOS=linux $(GOLANGCI) run --config $(LINTCONF) --build-tags e2e ./test/e2e/

build:                      ## the provider for Linux hosts: bin/kevaso-provider-juicefs-linux-{amd64,arm64}
	@for a in $(ARCHES); do \
		echo "bin/$(BIN)-linux-$$a"; \
		CGO_ENABLED=0 GOOS=linux GOARCH=$$a go build -trimpath -o bin/$(BIN)-linux-$$a ./cmd/kevaso-provider-juicefs || exit 1; \
	done

SHA256 := $(shell command -v sha256sum >/dev/null 2>&1 && echo sha256sum || echo 'shasum -a 256')

# provider.yaml is phony: it writes bin/provider.yaml, never the template at the top.
provider.yaml: build        ## bin/provider.yaml: the sources under BASE_URL, with the binaries' sha256s
	@test -n "$(BASE_URL)" || { echo "set BASE_URL to where bin/ is served, e.g. make provider.yaml BASE_URL=http://host:8000"; exit 1; }
	@sed -e 's|@BASE_URL@|$(patsubst %/,%,$(BASE_URL))|g' \
		-e "s|@SHA256_LINUX_AMD64@|$$($(SHA256) bin/$(BIN)-linux-amd64 | cut -d' ' -f1)|g" \
		-e "s|@SHA256_LINUX_ARM64@|$$($(SHA256) bin/$(BIN)-linux-arm64 | cut -d' ' -f1)|g" \
		provider.yaml > bin/provider.yaml
	@echo bin/provider.yaml

e2e:                        ## on real Linodes: costs money; needs KEVASO_LINODE_TOKEN_FILE (README)
	@test -n "$$KEVASO_LINODE_TOKEN_FILE" || { echo "set KEVASO_LINODE_TOKEN_FILE to a file holding a Linode API token"; exit 1; }
	go test -tags e2e -count=1 -v -timeout 100m -run TestJuiceFS ./test/e2e/
