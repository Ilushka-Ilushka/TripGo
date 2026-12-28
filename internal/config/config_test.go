package config

import (
	"os"
	"strings"
	"testing"
)

func validEnvironment(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{"PUSH_RETRY_MAX_ATTEMPTS": "3", "PUSH_BACKOFF_INITIAL": "100ms", "PUSH_BACKOFF_MAX": "2s", "PUSH_BACKOFF_MULTIPLIER": "2", "PUSH_BACKOFF_JITTER": "0.2", "PUSH_RATE_LIMIT_RPS": "20", "PUSH_RATE_LIMIT_BURST": "40", "PUSH_ATTEMPT_TIMEOUT": "200ms", "BROKER_PUBLISH_ATTEMPT_TIMEOUT": "500ms", "OUTBOX_POLL_INTERVAL": "1s", "OUTBOX_BATCH_SIZE": "100"} {
		t.Setenv(name, value)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
	t.Setenv("OTEL_TRACES_SAMPLER", "parentbased_always_on")
	t.Setenv("GRPC_ADDR", ":9091")
	t.Setenv("PUSH_GRPC_ADDR", "localhost:9090")
	t.Setenv("BROKER_BROKERS", "localhost:9092")
	for name, value := range map[string]string{"TRIP_EVENTS_TOPIC": "trip.events.v1", "TRIP_COMMANDS_TOPIC": "trip.commands.v1", "TRIP_COMMANDS_DLQ_TOPIC": "trip.commands.v1.dlq", "CONSUMER_GROUP": "trip-service", "BROKER_PUBLISH_TIMEOUT": "2s", "BROKER_COMMIT_TIMEOUT": "2s", "BROKER_POLL_TIMEOUT": "1s", "BROKER_LAG_INTERVAL": "5s", "BROKER_MAX_PARTITIONS": "4", "BROKER_MAX_POLL_RECORDS": "100"} {
		t.Setenv(name, value)
	}
	t.Setenv("POSITION_WORKERS", "4")
	t.Setenv("POSITION_QUEUE_SIZE", "100")
	t.Setenv("POSITION_SCAN_BATCH_SIZE", "100")
	t.Setenv("POSITION_STALE_AFTER", "60s")
	t.Setenv("POSITION_CHECK_INTERVAL", "30s")
	t.Setenv("PUSH_REQUEST_TIMEOUT", "1s")
	for k, v := range map[string]string{"HTTP_ADDR": ":8080", "LOG_LEVEL": "info", "DATABASE_URL": "postgres://example.invalid/db", "SHUTDOWN_TIMEOUT": "10s", "HTTP_READ_TIMEOUT": "10s", "HTTP_READ_HEADER_TIMEOUT": "3s", "HTTP_WRITE_TIMEOUT": "15s", "HTTP_IDLE_TIMEOUT": "60s", "DATABASE_CONNECT_TIMEOUT": "5s", "DATABASE_QUERY_TIMEOUT": "3s", "DATABASE_MAX_CONN_LIFETIME": "30m", "DATABASE_MAX_CONNS": "10", "DATABASE_MIN_CONNS": "2"} {
		t.Setenv(k, v)
	}
}

func TestLoad(t *testing.T) {
	validEnvironment(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.MaxConns != 10 || cfg.OTLPProtocol != "grpc" {
		t.Fatalf("unexpected config %#v", cfg)
	}
}

func TestRejectInvalidEnvironment(t *testing.T) {
	for _, tc := range []struct{ name, value string }{{"HTTP_ADDR", "wrong"}, {"LOG_LEVEL", "verbose"}, {"DATABASE_URL", ""}, {"DATABASE_MAX_CONNS", "0"}, {"DATABASE_MIN_CONNS", "11"}, {"DATABASE_QUERY_TIMEOUT", "0s"}, {"HTTP_READ_TIMEOUT", "-1s"}} {
		t.Run(tc.name, func(t *testing.T) {
			validEnvironment(t)
			t.Setenv(tc.name, tc.value)
			if _, err := Load(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestPositionConfig(t *testing.T) {
	for _, name := range []string{"PUSH_GRPC_ADDR", "POSITION_WORKERS", "POSITION_QUEUE_SIZE", "POSITION_SCAN_BATCH_SIZE", "POSITION_STALE_AFTER", "POSITION_CHECK_INTERVAL", "PUSH_REQUEST_TIMEOUT"} {
		t.Run(name, func(t *testing.T) {
			validEnvironment(t)
			invalid := "0"
			if name == "PUSH_GRPC_ADDR" {
				invalid = ""
			}
			t.Setenv(name, invalid)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("invalid %s: %v", name, err)
			}
		})
	}
}

func TestBrokerAndGRPCConfig(t *testing.T) {
	for _, tc := range []struct{ name, value string }{{"GRPC_ADDR", "wrong"}, {"BROKER_BROKERS", "localhost:9092,"}, {"BROKER_BROKERS", ""}, {"TRIP_EVENTS_TOPIC", ""}, {"CONSUMER_GROUP", ""}, {"BROKER_MAX_PARTITIONS", "0"}, {"BROKER_MAX_POLL_RECORDS", "-1"}, {"BROKER_COMMIT_TIMEOUT", "0s"}} {
		t.Run(tc.name+tc.value, func(t *testing.T) {
			validEnvironment(t)
			t.Setenv(tc.name, tc.value)
			if _, err := Load(); err == nil {
				t.Fatal("expected config error")
			}
		})
	}
}

func TestExampleDocumentsRequiredVariables(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("invalid example line %q", line)
		}
		t.Setenv(name, value)
	}
	if _, err = Load(); err != nil {
		t.Fatal(err)
	}
}
