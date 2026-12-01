GO ?= go
GOLANGCI_LINT ?= golangci-lint
BINARY ?= snapclient-go

.PHONY: all release test lint
all: release

release:
	CGO_ENABLED=1 $(GO) build -trimpath -ldflags="-s -w" -o "$(BINARY)" .

test:
	CGO_ENABLED=1 $(GO) test ./...

lint:
	CGO_ENABLED=1 $(GOLANGCI_LINT) run ./...
