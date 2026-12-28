// Package telemetry builds the per-service logging, tracing and metrics pipeline.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const service = "trip-service"

type Config struct {
	Endpoint, Protocol  string
	Sampler, SamplerArg string
	Version, LogLevel   string
	InternalError       func(http.ResponseWriter, *http.Request)
}

type Telemetry struct {
	Logger             *slog.Logger
	TracerProvider     trace.TracerProvider
	MeterProvider      metric.MeterProvider
	DBTracer           pgx.QueryTracer
	positions          positionMetrics
	outbox             outboxMetrics
	created, completed metric.Int64Counter
	active             metric.Int64UpDownCounter
	duration           metric.Float64Histogram
	internalError      func(http.ResponseWriter, *http.Request)
	shutdown           func(context.Context) error
}

func New(ctx context.Context, cfg Config) (*Telemetry, error) {
	var level slog.Level
	if cfg.LogLevel != "" {
		if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
			return nil, fmt.Errorf("log level: %w", err)
		}
	}
	sampler, err := newSampler(cfg.Sampler, cfg.SamplerArg)
	if err != nil {
		return nil, err
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	res := resource.NewSchemaless(
		attribute.String("service.name", service),
		attribute.String("service.namespace", "tripgo"),
		attribute.String("service.version", cfg.Version),
		attribute.String("deployment.environment", "local"),
	)
	traces := []sdktrace.TracerProviderOption{sdktrace.WithResource(res), sdktrace.WithSampler(sampler)}
	metrics := []sdkmetric.Option{sdkmetric.WithResource(res)}
	if cfg.Endpoint != "" {
		te, me, err := exporters(ctx, cfg)
		if err != nil {
			return nil, fmt.Errorf("OTLP exporters: %w", err)
		}
		traces = append(traces, sdktrace.WithBatcher(te))
		metrics = append(metrics, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me, sdkmetric.WithInterval(10*time.Second))))
	}
	tp, mp := sdktrace.NewTracerProvider(traces...), sdkmetric.NewMeterProvider(metrics...)
	t := &Telemetry{
		Logger:         newLogger(os.Stdout, level),
		TracerProvider: tp,
		MeterProvider:  mp,
		internalError:  cfg.InternalError,
		shutdown: func(ctx context.Context) error {
			// The gauge callback may issue a final traced query during shutdown.
			return errors.Join(mp.Shutdown(ctx), tp.Shutdown(ctx))
		},
	}
	if err := t.instruments(); err != nil {
		return nil, errors.Join(err, t.Shutdown(ctx))
	}
	return t, nil
}

func (t *Telemetry) Shutdown(ctx context.Context) error { return t.shutdown(ctx) }

func exporters(ctx context.Context, cfg Config) (sdktrace.SpanExporter, sdkmetric.Exporter, error) {
	endpoint := cfg.Endpoint
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, nil, errors.New("invalid OTLP endpoint")
	}
	var te sdktrace.SpanExporter
	var me sdkmetric.Exporter
	switch cfg.Protocol {
	case "", "grpc":
		te, err = otlptracegrpc.New(ctx, otlptracegrpc.WithEndpointURL(endpoint))
		if err != nil {
			return nil, nil, err
		}
		me, err = otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpointURL(endpoint))
	case "http/protobuf":
		te, err = otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(u.JoinPath("v1/traces").String()))
		if err != nil {
			return nil, nil, err
		}
		me, err = otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(u.JoinPath("v1/metrics").String()))
	default:
		return nil, nil, fmt.Errorf("unsupported OTLP protocol %q", cfg.Protocol)
	}
	if err != nil {
		err = errors.Join(err, te.Shutdown(ctx))
	}
	return te, me, err
}

func newSampler(name, arg string) (sdktrace.Sampler, error) {
	if name == "" {
		name = "parentbased_always_on"
	}
	root, parent := strings.CutPrefix(name, "parentbased_")
	var sampler sdktrace.Sampler
	switch root {
	case "always_on":
		sampler = sdktrace.AlwaysSample()
	case "always_off":
		sampler = sdktrace.NeverSample()
	case "traceidratio":
		if arg == "" {
			arg = "1"
		}
		ratio, err := strconv.ParseFloat(arg, 64)
		if err != nil || math.IsNaN(ratio) || ratio < 0 || ratio > 1 {
			return nil, errors.New("trace sampling ratio must be in [0,1]")
		}
		sampler = sdktrace.TraceIDRatioBased(ratio)
	default:
		return nil, fmt.Errorf("unknown trace sampler %q", name)
	}
	if parent {
		sampler = sdktrace.ParentBased(sampler)
	}
	return sampler, nil
}

type correlated struct{ slog.Handler }

func newLogger(out io.Writer, level slog.Level) *slog.Logger {
	h := slog.NewJSONHandler(out, &slog.HandlerOptions{Level: level})
	return slog.New(correlated{h}).With("service", service)
}

func (h correlated) WithAttrs(a []slog.Attr) slog.Handler { return correlated{h.Handler.WithAttrs(a)} }
func (h correlated) WithGroup(name string) slog.Handler   { return correlated{h.Handler.WithGroup(name)} }
func (h correlated) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}
