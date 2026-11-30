GO ?= go
BINARY ?= snapclient-go

.PHONY: all release test
all: release

release:
	CGO_ENABLED=1 $(GO) build -trimpath -ldflags="-s -w" -o "$(BINARY)" .

test:
	CGO_ENABLED=1 $(GO) test ./...
