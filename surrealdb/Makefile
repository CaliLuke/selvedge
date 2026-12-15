.PHONY: build check

GOLANGCI_LINT ?= $(shell command -v golangci-lint || printf '%s/bin/golangci-lint' "$$(go env GOPATH)")
# Keep the link directory stable even if the user has set CARGO_TARGET_DIR.
export CARGO_TARGET_DIR := $(CURDIR)/native/target
export CGO_ENABLED := 1
export CARGO_BUILD_JOBS ?= 3

build:
	cd native && cargo build --locked
	go build ./...

check: build
	cd native && cargo fmt --check && cargo clippy --locked --no-deps -- -D warnings
	go mod tidy -diff
	go vet ./...
	"$(GOLANGCI_LINT)" run
	"$(GOLANGCI_LINT)" run --enable-only=maintidx,dupl --tests=false
	go test -race -count=1 -timeout=3m -coverprofile=native/target/coverage.out ./...
	go tool cover -func=native/target/coverage.out >native/target/coverage.txt
	awk '/^total:/ {print; ok = $$3 + 0 >= 80} END {exit !ok}' native/target/coverage.txt
