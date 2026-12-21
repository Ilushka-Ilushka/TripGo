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
-include .env
export
export GOCACHE := $(CURDIR)/.cache/go-build
export GOMODCACHE := $(CURDIR)/.cache/mod
export GOPATH := $(CURDIR)/.cache/gopath

.PHONY: run build test vet lint generate migrate migrate-down
run:
	go run ./cmd/trip-service
build:
	go build ./...
test:
	go test -race -count=2 ./...
vet:
	go vet ./...
lint: vet
# Lab 02 introduces golangci-lint; lab 01 uses the built-in analyzer.
generate:
	go tool oapi-codegen -config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
migrate:
	@test -n "$(DATABASE_URL)" || (echo 'DATABASE_URL is required' >&2; exit 1)
	@go tool goose -dir migrations postgres "$(DATABASE_URL)" up
migrate-down:
	@test -n "$(DATABASE_URL)" || (echo 'DATABASE_URL is required' >&2; exit 1)
	@go tool goose -dir migrations postgres "$(DATABASE_URL)" down
