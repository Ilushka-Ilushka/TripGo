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
GRPC_ADDR ?= :9091
PUSH_GRPC_ADDR ?= localhost:9090
BROKER_BROKERS ?= localhost:9092
TRIP_EVENTS_TOPIC ?= trip.events.v1
TRIP_COMMANDS_TOPIC ?= trip.commands.v1
TRIP_COMMANDS_DLQ_TOPIC ?= trip.commands.v1.dlq
CONSUMER_GROUP ?= trip-service
BROKER_PUBLISH_TIMEOUT ?= 2s
BROKER_COMMIT_TIMEOUT ?= 2s
BROKER_POLL_TIMEOUT ?= 1s
BROKER_LAG_INTERVAL ?= 5s
BROKER_MAX_PARTITIONS ?= 4
BROKER_MAX_POLL_RECORDS ?= 100
PUSH_RETRY_MAX_ATTEMPTS ?= 3
PUSH_BACKOFF_INITIAL ?= 100ms
PUSH_BACKOFF_MAX ?= 2s
PUSH_BACKOFF_MULTIPLIER ?= 2.0
PUSH_BACKOFF_JITTER ?= 0.2
PUSH_RATE_LIMIT_RPS ?= 20
PUSH_RATE_LIMIT_BURST ?= 40
PUSH_ATTEMPT_TIMEOUT ?= 200ms
BROKER_PUBLISH_ATTEMPT_TIMEOUT ?= 500ms
OUTBOX_POLL_INTERVAL ?= 1s
OUTBOX_BATCH_SIZE ?= 100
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
generate: generate-proto
	go tool oapi-codegen -config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	go generate ./internal/...

# Both published go_package paths refer to other modules. Override them for
# both plugins rather than editing the original contracts.
MODULE := github.com/Ilushka-Ilushka/TripGo
PROTO_TOOLS := .cache/protobuf-29.3
PROTOC ?= $(PROTO_TOOLS)/bin/protoc
PROTO_INCLUDE ?= $(dir $(PROTOC))../include
PROTO_MAP := module=$(MODULE),Mtrip/v1/trip_service.proto=$(MODULE)/internal/generated/trip/v1;tripv1,Mpush/v1/push.proto=$(MODULE)/internal/generated/push/v1;pushv1

.PHONY: generate-proto
generate-proto: $(PROTOC)
	mkdir -p $(PROTO_TOOLS)/bin
	go build -mod=readonly -o $(PROTO_TOOLS)/bin/ google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc
	PATH="$(CURDIR)/$(PROTO_TOOLS)/bin:$$PATH" "$(PROTOC)" -I contracts/proto -I "$(PROTO_INCLUDE)" \
	  --go_out=. --go_opt='$(PROTO_MAP)' --go-grpc_out=. --go-grpc_opt='$(PROTO_MAP)' \
	  trip/v1/trip_service.proto push/v1/push.proto

$(PROTO_TOOLS)/bin/protoc:
	test "$$(uname -sm)" = 'Linux x86_64'
	mkdir -p $(PROTO_TOOLS)
	curl -qfsSL https://github.com/protocolbuffers/protobuf/releases/download/v29.3/protoc-29.3-linux-x86_64.zip -o $(PROTO_TOOLS)/protoc.zip
	echo '3e866620c5be27664f3d2fa2d656b5f3e09b5152b42f1bedbf427b333e90021a  $(PROTO_TOOLS)/protoc.zip' | sha256sum -c -
	unzip -qo $(PROTO_TOOLS)/protoc.zip -d $(PROTO_TOOLS)

migrate:
	@test -n "$(DATABASE_URL)" || (echo 'DATABASE_URL is required' >&2; exit 1)
	@go tool goose -dir migrations postgres "$(DATABASE_URL)" up
migrate-down:
	@test -n "$(DATABASE_URL)" || (echo 'DATABASE_URL is required' >&2; exit 1)
	@go tool goose -dir migrations postgres "$(DATABASE_URL)" down
