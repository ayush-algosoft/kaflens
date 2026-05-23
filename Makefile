SHELL := /bin/bash
GO    ?= go
PKG   := ./...

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT)

.PHONY: help
help:
	@echo "Targets:"
	@echo "  make build       - build all binaries into ./bin"
	@echo "  make test        - run unit tests"
	@echo "  make test-race   - run tests with the race detector"
	@echo "  make cover       - run tests and emit coverage.html"
	@echo "  make vet         - go vet"
	@echo "  make tidy        - go mod tidy"
	@echo "  make up          - docker compose up (build + run full stack)"
	@echo "  make down        - docker compose down -v"
	@echo "  make logs        - tail logs for all kaflens services"

.PHONY: build
build:
	mkdir -p bin
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/kaflens-collector ./cmd/collector
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/kaflens-api       ./cmd/api
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/kaflens-detector  ./cmd/detector

.PHONY: test
test:
	$(GO) test -count=1 $(PKG)

.PHONY: test-race
test-race:
	$(GO) test -race -count=1 $(PKG)

.PHONY: cover
cover:
	$(GO) test -coverprofile=coverage.txt -covermode=atomic $(PKG)
	$(GO) tool cover -html=coverage.txt -o coverage.html

.PHONY: vet
vet:
	$(GO) vet $(PKG)

.PHONY: tidy
tidy:
	$(GO) mod tidy

.PHONY: up
up:
	docker compose up --build -d

.PHONY: down
down:
	docker compose down -v

.PHONY: logs
logs:
	docker compose logs -f collector api detector
