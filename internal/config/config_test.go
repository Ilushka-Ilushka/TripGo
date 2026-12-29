package config

import (
	"os"
	"strings"
	"testing"
)

func validEnvironment(t *testing.T) {
	t.Helper()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
	t.Setenv("OTEL_TRACES_SAMPLER", "parentbased_always_on")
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
