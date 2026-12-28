// Package config reads and validates the service environment.
package config

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr, DatabaseURL                                                      string
	OTLPEndpoint, OTLPProtocol, TracesSampler, TracesSamplerArg, Version       string
	LogLevel                                                                   slog.Level
	ShutdownTimeout, ReadTimeout, ReadHeaderTimeout, WriteTimeout, IdleTimeout time.Duration
	ConnectTimeout, QueryTimeout, MaxConnLifetime                              time.Duration
	MaxConns, MinConns                                                         int32
	GRPCAddr, PushGRPCAddr                                                     string
	BrokerBrokers                                                              []string
	EventsTopic, CommandsTopic, DLQTopic, ConsumerGroup                        string
	PublishTimeout, CommitTimeout, PollTimeout, LagInterval                    time.Duration
	MaxPartitions, MaxPollRecords                                              int
	PositionCheckInterval, PositionStaleAfter, PushRequestTimeout              time.Duration
	PositionWorkers, PositionQueueSize, PositionScanBatchSize                  int
	PushAttemptTimeout, BrokerAttemptTimeout, BackoffInitial, BackoffMax       time.Duration
	RetryMaxAttempts, PushRateBurst                                            int
	BackoffMultiplier, BackoffJitter, PushRateRPS                              float64
	OutboxPollInterval                                                         time.Duration
	OutboxBatchSize                                                            int
}

func Load() (Config, error) {
	var c Config
	var err error
	required := func(name string) (string, error) {
		v := os.Getenv(name)
		if v == "" {
			return "", fmt.Errorf("%s is required", name)
		}
		return v, nil
	}
	if c.HTTPAddr, err = required("HTTP_ADDR"); err != nil {
		return c, err
	}
	if _, _, err = net.SplitHostPort(c.HTTPAddr); err != nil {
		return c, fmt.Errorf("HTTP_ADDR: %w", err)
	}
	if c.DatabaseURL, err = required("DATABASE_URL"); err != nil {
		return c, err
	}
	if err = c.loadMessaging(required); err != nil {
		return c, err
	}
	if c.OTLPEndpoint, err = required("OTEL_EXPORTER_OTLP_ENDPOINT"); err != nil {
		return c, err
	}
	if c.OTLPProtocol, err = required("OTEL_EXPORTER_OTLP_PROTOCOL"); err != nil {
		return c, err
	}
	if c.OTLPProtocol != "grpc" && c.OTLPProtocol != "http/protobuf" {
		return c, fmt.Errorf("unsupported OTEL_EXPORTER_OTLP_PROTOCOL %q", c.OTLPProtocol)
	}
	if c.TracesSampler, err = required("OTEL_TRACES_SAMPLER"); err != nil {
		return c, err
	}
	c.TracesSamplerArg = os.Getenv("OTEL_TRACES_SAMPLER_ARG")
	c.Version = os.Getenv("SERVICE_VERSION")
	if c.Version == "" {
		c.Version = "dev"
	}
	level, err := required("LOG_LEVEL")
	if err != nil {
		return c, err
	}
	if err = c.LogLevel.UnmarshalText([]byte(level)); err != nil {
		return c, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	for name, dst := range map[string]*time.Duration{
		"BROKER_PUBLISH_TIMEOUT": &c.PublishTimeout, "BROKER_COMMIT_TIMEOUT": &c.CommitTimeout, "BROKER_POLL_TIMEOUT": &c.PollTimeout, "BROKER_LAG_INTERVAL": &c.LagInterval,
		"POSITION_CHECK_INTERVAL": &c.PositionCheckInterval, "POSITION_STALE_AFTER": &c.PositionStaleAfter, "PUSH_REQUEST_TIMEOUT": &c.PushRequestTimeout,
		"SHUTDOWN_TIMEOUT": &c.ShutdownTimeout, "HTTP_READ_TIMEOUT": &c.ReadTimeout, "HTTP_READ_HEADER_TIMEOUT": &c.ReadHeaderTimeout, "HTTP_WRITE_TIMEOUT": &c.WriteTimeout, "HTTP_IDLE_TIMEOUT": &c.IdleTimeout, "DATABASE_CONNECT_TIMEOUT": &c.ConnectTimeout, "DATABASE_QUERY_TIMEOUT": &c.QueryTimeout, "DATABASE_MAX_CONN_LIFETIME": &c.MaxConnLifetime,
	} {
		v, e := required(name)
		if e != nil {
			return c, e
		}
		d, e := time.ParseDuration(v)
		if e != nil || d <= 0 {
			return c, fmt.Errorf("%s must be a positive duration", name)
		}
		*dst = d
	}
	for name, dst := range map[string]*int32{"DATABASE_MAX_CONNS": &c.MaxConns, "DATABASE_MIN_CONNS": &c.MinConns} {
		v, e := required(name)
		if e != nil {
			return c, e
		}
		n, e := strconv.ParseInt(v, 10, 32)
		if e != nil || n < 0 {
			return c, fmt.Errorf("%s must be a nonnegative int32", name)
		}
		*dst = int32(n)
	}
	if c.MaxConns == 0 || c.MinConns > c.MaxConns {
		return c, fmt.Errorf("pool requires 0 <= DATABASE_MIN_CONNS <= DATABASE_MAX_CONNS and max > 0")
	}
	for name, dst := range map[string]*int{"POSITION_WORKERS": &c.PositionWorkers, "POSITION_QUEUE_SIZE": &c.PositionQueueSize, "POSITION_SCAN_BATCH_SIZE": &c.PositionScanBatchSize, "BROKER_MAX_PARTITIONS": &c.MaxPartitions, "BROKER_MAX_POLL_RECORDS": &c.MaxPollRecords} {
		n, e := strconv.ParseInt(os.Getenv(name), 10, 32)
		if e != nil || n <= 0 {
			return c, fmt.Errorf("%s must be a positive integer", name)
		}
		*dst = int(n)
	}
	if err = c.loadResilience(); err != nil {
		return c, err
	}
	return c, nil
}
