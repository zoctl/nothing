.DEFAULT_GOAL := help
.PHONY: help build install test vet cross dist pins package release check cover clean

BINDIR ?= $(HOME)/.local/bin
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
# The agent needs Unix (process groups, signals); macOS builds are for
# the CLI and for tests.
PLATFORMS := darwin/arm64 darwin/amd64 linux/arm64 linux/amd64 linux/arm
# What `package` puts in the zgap bundle, and the bundle's architecture.
ARCH ?= arm64
ZGAP ?= zgap
# The bundle's version: VERSION without its v (0.1.0 for v0.1.0).
PKGVERSION ?= $(patsubst v%,%,$(VERSION))
SHA256 = $(shell command -v sha256sum >/dev/null 2>&1 && echo sha256sum || echo shasum -a 256)

help:
	@printf '%s\n' \
		'Build' \
		'  build    build bin/nothing' \
		'  install  install nothing into BINDIR (default ~/.local/bin)' \
		'  dist     build nothing for each of PLATFORMS into dist/, with checksums.txt' \
		'  package  build the linux/$$ARCH zgap bundle into dist/ (ARCH=arm64)' \
		'  release  dist, then the arm64 and amd64 bundles, all in checksums.txt' \
		'' \
		'Checks' \
		'  test     run tests with the race detector' \
		'  vet      run go vet' \
		'  cross    compile every package for each of PLATFORMS, without cgo' \
		'  pins     go.mod and everything.hcl name the same Go' \
		'  check    run pins, gofmt, the cgo check, vet, test, cross and check the examples' \
		'' \
		'Other' \
		'  cover    write coverage to cover.out and print a summary' \
		'  clean    remove bin/, dist/, build/ and cover.out'

build:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o bin/nothing ./cmd/nothing

install: build
	install -d "$(BINDIR)"
	install -m 0755 bin/nothing "$(BINDIR)/nothing"

test:
	go test -race ./...

vet:
	go vet ./...

cross:
	@for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; echo "build $$os/$$arch"; \
		GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 go build ./... || exit 1; \
	done

dist:
	@rm -rf dist && mkdir -p dist
	@for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; \
		echo "dist/nothing-$$os-$$arch"; \
		GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o dist/nothing-$$os-$$arch ./cmd/nothing || exit 1; \
	done
	cd dist && $(SHA256) nothing-* > checksums.txt

# zgap takes files next to zgap.yaml and its version from there, so the
# package is staged in build/pkg as version $(PKGVERSION).
package:
	@rm -rf build/pkg && mkdir -p build/pkg/bin dist
	cp deploy/agent.yaml deploy/token deploy/nothing.service deploy/nothing-supervisor.service build/pkg/
	sed 's/^version: .*/version: $(PKGVERSION)/' deploy/zgap.yaml > build/pkg/zgap.yaml
	GOOS=linux GOARCH=$(ARCH) CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o build/pkg/bin/nothing ./cmd/nothing
	$(ZGAP) create build/pkg --arch $(ARCH) -o dist

# What a GitHub release carries (.github/workflows/release.yml).
release: dist
	$(MAKE) --no-print-directory package ARCH=arm64
	$(MAKE) --no-print-directory package ARCH=amd64
	cd dist && $(SHA256) nothing-* > checksums.txt

# go.mod's toolchain line sets the Go that CI and a release build with;
# everything.hcl pins the one everything's actions fetch. A Go bump moves
# both.
pins:
	@want=$$(sed -n 's/^toolchain go//p' go.mod); \
	for f in everything.hcl everything.hcl.lock; do \
		grep -q "version *= *\"$$want\"" $$f || { echo "$$f doesn't pin Go $$want, go.mod's toolchain: set it there, then everything lock -upgrade"; exit 1; }; \
	done

check: pins
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo 'gofmt needed'; exit 1; }
	@cgo="$$(CGO_ENABLED=1 go list -deps -f '{{if and .CgoFiles (not .Standard)}}{{.ImportPath}}{{end}}' ./...)"; test -z "$$cgo" || { echo "cgo in: $$cgo"; exit 1; }
	go vet ./...
	go test -race ./...
	@$(MAKE) --no-print-directory cross
	go run ./cmd/nothing check -f examples

cover:
	go test -coverprofile=cover.out ./...
	go tool cover -func=cover.out | tail -1

clean:
	rm -rf bin dist build cover.out
