SHELL := /bin/sh
# Local defaults do not override explicitly exported values. Infrastructure .env
# wins over defaults; command-line make assignments have the highest priority.
HTTP_ADDR ?= :8080
LOG_LEVEL ?= info
SHUTDOWN_TIMEOUT ?= 10s
HTTP_READ_TIMEOUT ?= 10s
HTTP_READ_HEADER_TIMEOUT ?= 3s
HTTP_WRITE_TIMEOUT ?= 15s
HTTP_IDLE_TIMEOUT ?= 60s
DATABASE_MAX_CONNS ?= 10
DATABASE_MIN_CONNS ?= 2
DATABASE_MAX_CONN_LIFETIME ?= 30m
DATABASE_CONNECT_TIMEOUT ?= 5s
DATABASE_QUERY_TIMEOUT ?= 3s
OTEL_EXPORTER_OTLP_ENDPOINT ?= http://localhost:4317
OTEL_EXPORTER_OTLP_PROTOCOL ?= grpc
OTEL_TRACES_SAMPLER ?= parentbased_always_on
OTEL_TRACES_SAMPLER_ARG ?= 1
SERVICE_VERSION ?= dev
POSITION_CHECK_INTERVAL ?= 30s
POSITION_STALE_AFTER ?= 60s
POSITION_WORKERS ?= 4
POSITION_QUEUE_SIZE ?= 100
POSITION_SCAN_BATCH_SIZE ?= 100
PUSH_REQUEST_TIMEOUT ?= 1s
-include .env
export
export GOCACHE := $(CURDIR)/.cache/go-build
export GOMODCACHE := $(CURDIR)/.cache/mod
export GOPATH := $(CURDIR)/.cache/gopath
export GOLANGCI_LINT_CACHE := $(CURDIR)/.cache/lint

.PHONY: run build test test-integration vet lint generate migrate migrate-down
run:
	go run ./cmd/trip-service
build:
	go build ./...
test:
	go test -race -count=2 -coverprofile=.cache/coverage.out ./...
	go tool cover -func=.cache/coverage.out
test-integration:
	@test -n "$(TEST_DATABASE_URL)" || (echo 'TEST_DATABASE_URL is required' >&2; exit 1)
	go test -race -count=2 -tags=integration ./...
vet:
	go vet ./...
lint:
	golangci-lint run ./...
generate:
	go tool oapi-codegen -config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	go generate ./internal/...
migrate:
	@test -n "$(DATABASE_URL)" || (echo 'DATABASE_URL is required' >&2; exit 1)
	@go tool goose -dir migrations postgres "$(DATABASE_URL)" up
migrate-down:
	@test -n "$(DATABASE_URL)" || (echo 'DATABASE_URL is required' >&2; exit 1)
	@go tool goose -dir migrations postgres "$(DATABASE_URL)" down
