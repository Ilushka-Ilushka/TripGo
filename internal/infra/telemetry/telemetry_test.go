package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type fixture struct {
	*Telemetry
	logs   bytes.Buffer
	spans  *tracetest.SpanRecorder
	reader *sdkmetric.ManualReader
}

func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{reader: sdkmetric.NewManualReader(), spans: tracetest.NewSpanRecorder()}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(f.spans))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))
	t.Cleanup(func() {
		if err := errors.Join(mp.Shutdown(context.Background()), tp.Shutdown(context.Background())); err != nil {
			t.Error(err)
		}
	})
	f.Telemetry = &Telemetry{
		Logger: newLogger(&f.logs, slog.LevelInfo), TracerProvider: tp, MeterProvider: mp,
		internalError: func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "internal_error", 500) },
	}
	if err := f.instruments(); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) collect(t *testing.T) map[string]metricdata.Metrics {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := f.reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	result := make(map[string]metricdata.Metrics)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if _, duplicate := result[m.Name]; duplicate {
				t.Fatalf("duplicate %s", m.Name)
			}
			result[m.Name] = m
		}
	}
	return result
}

func TestHTTP(t *testing.T) {
	const route = "/api/v1/trips/{tripId}"
	for _, tc := range []struct {
		name   string
		status int
		level  string
		panics bool
	}{
		{"success", 200, "INFO", false},
		{"client error", 409, "INFO", false},
		{"server error", 503, "ERROR", false},
		{"partial write then panic", 500, "ERROR", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t)
			router := chi.NewRouter()
			router.Get(route, func(w http.ResponseWriter, _ *http.Request) {
				if tc.panics {
					w.Header().Set("Location", "private")
					_, _ = w.Write([]byte("private"))
					panic("private")
				}
				w.WriteHeader(tc.status)
			})
			req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/private?private", nil)
			req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
			rec := httptest.NewRecorder()
			f.HTTP(router).ServeHTTP(rec, req)
			if rec.Code != tc.status || rec.Header().Get("Location") != "" || tc.panics && !strings.Contains(rec.Body.String(), "internal_error") {
				t.Fatal(rec)
			}
			spans := f.spans.Ended()
			if len(spans) != 1 || spans[0].Name() != "GET "+route || !spans[0].Parent().IsRemote() {
				t.Fatalf("unexpected spans: %v", spans)
			}
			span := spans[0]
			attrs := attribute.NewSet(span.Attributes()...)
			if (span.Status().Code == codes.Error) != (tc.status >= 500) || attrs.HasValue("error.type") != (tc.status >= 500) {
				t.Fatal(span.Status(), attrs)
			}
			var log map[string]any
			if err := json.Unmarshal(f.logs.Bytes(), &log); err != nil {
				t.Fatal(err)
			}
			if log["status"] != float64(tc.status) || log["level"] != tc.level || log["route"] != route ||
				log["trace_id"] != span.SpanContext().TraceID().String() || log["span_id"] != span.SpanContext().SpanID().String() ||
				log["service"] != service || strings.Contains(f.logs.String(), "private") || (log["stack"] != nil) != tc.panics {
				t.Fatal(log)
			}
			m := f.collect(t)
			active := m["http.server.active_requests"].Data.(metricdata.Sum[int64])
			if active.IsMonotonic || len(active.DataPoints) != 1 || active.DataPoints[0].Value != 0 {
				t.Fatal(active)
			}
			duration := m["http.server.request.duration"]
			pts := duration.Data.(metricdata.Histogram[float64]).DataPoints
			want := attribute.NewSet(attribute.String("http.route", route), attribute.String("http.request.method", "GET"), attribute.Int("http.response.status_code", tc.status))
			if duration.Unit != "s" || len(pts) != 1 || pts[0].Count != 1 || !pts[0].Attributes.Equals(&want) {
				t.Fatal(duration)
			}
		})
	}
}

func TestDBSpanAndDuration(t *testing.T) {
	f := setup(t)
	ctx, parent := f.TracerProvider.Tracer(service).Start(t.Context(), "request")
	defer parent.End()
	ctx = f.DBTracer.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "INSERT INTO trips(id) VALUES ($1)"})
	f.DBTracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: &pgconn.PgError{Code: "23505"}})
	spans := f.spans.Ended()
	if len(spans) != 1 || spans[0].Parent().SpanID() != parent.SpanContext().SpanID() || spans[0].Status().Code != codes.Error {
		t.Fatal(spans)
	}
	want := attribute.NewSet(attribute.String("db.operation.name", "INSERT"), attribute.String("db.collection.name", "trips"), attribute.String("error.type", "23505"))
	attrs := attribute.NewSet(spans[0].Attributes()...)
	for _, kv := range want.ToSlice() {
		if v, _ := attrs.Value(kv.Key); v != kv.Value {
			t.Fatal(attrs)
		}
	}
	duration := f.collect(t)["db.client.operation.duration"]
	pts := duration.Data.(metricdata.Histogram[float64]).DataPoints
	if duration.Unit != "s" || len(pts) != 1 || pts[0].Count != 1 || !pts[0].Attributes.Equals(&want) {
		t.Fatal(duration)
	}
}

func TestTripMetrics(t *testing.T) {
	f := setup(t)
	if err := f.RegisterActiveTrips(func(context.Context) (int64, error) { return 9, nil }); err != nil {
		t.Fatal(err)
	}
	f.TripCreated(t.Context())
	f.TripCreated(t.Context())
	f.TripCompleted(t.Context())
	m := f.collect(t)
	for name, want := range map[string]int64{"tripgo.trips.created": 2, "tripgo.trips.completed": 1} {
		sum := m[name].Data.(metricdata.Sum[int64])
		if !sum.IsMonotonic || sum.DataPoints[0].Value != want {
			t.Fatal(sum)
		}
	}
	if value := m["tripgo.trips.active"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value; value != 9 {
		t.Fatal(value)
	}
}

func TestExportOnShutdown(t *testing.T) {
	var exported sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exported.Store(r.URL.Path, r.Header.Get("Content-Type"))
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tel, err := New(ctx, Config{Protocol: "http/protobuf", Endpoint: server.URL + "/otel", Sampler: "parentbased_traceidratio", SamplerArg: "1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := tel.TracerProvider.Tracer(service).Start(ctx, "test")
	tel.TripCreated(ctx)
	span.End()
	if err := tel.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/otel/v1/traces", "/otel/v1/metrics"} {
		if typ, _ := exported.Load(path); typ != "application/x-protobuf" {
			t.Errorf("%s: %v", path, typ)
		}
	}
}
