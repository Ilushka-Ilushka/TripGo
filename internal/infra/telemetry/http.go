package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// HTTP wraps the whole router, including OpenAPI validation failures.
func (t *Telemetry) HTTP(router http.Handler) http.Handler {
	routes, _ := router.(chi.Routes)
	traced := otelhttp.NewHandler(t.logging(t.metrics(router)), service,
		otelhttp.WithTracerProvider(t.TracerProvider),
		otelhttp.WithPropagators(propagation.TraceContext{}),
		// Record the canonical HTTP series just once, independently of the
		// OTEL_SEMCONV_STABILITY_OPT_IN setting and also on panic.
		otelhttp.WithMeterProvider(noop.NewMeterProvider()),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method + " " + r.Pattern }),
	)
	return t.recoverer(routes, traced)
}

// These endpoints return small JSON documents, not streams. Delay committing
// bytes so recovery can replace even a partially written response safely.
type response struct {
	headers http.Header
	body    bytes.Buffer
	status  int
}

func (r *response) Header() http.Header { return r.headers }
func (r *response) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}
func (r *response) Write(p []byte) (int, error) { r.WriteHeader(http.StatusOK); return r.body.Write(p) }

type (
	requestKey struct{}
	request    struct {
		ctx    context.Context
		start  time.Time
		result response
		status int
	}
)

func (t *Telemetry) recoverer(routes chi.Routes, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := &request{
			ctx: r.Context(), start: time.Now(),
			result: response{headers: make(http.Header)},
			status: http.StatusInternalServerError,
		}
		r = r.WithContext(context.WithValue(r.Context(), requestKey{}, state))
		defer func() {
			if recover() != nil {
				t.logRequest(r, state, slog.String("stack", string(debug.Stack())))
				if t.internalError == nil {
					http.Error(w, "internal_error", http.StatusInternalServerError)
					return
				}
				t.internalError(w, r.WithContext(state.ctx))
			}
		}()
		r.Pattern = ""
		if routes != nil {
			r.Pattern = routes.Find(chi.NewRouteContext(), r.Method, r.URL.EscapedPath())
		}
		if r.Pattern == "" {
			r.Pattern = "unmatched"
		}
		next.ServeHTTP(&state.result, r)
		for key, values := range state.result.headers {
			w.Header()[key] = values
		}
		w.WriteHeader(state.status)
		_, _ = state.result.body.WriteTo(w)
	})
}

func (t *Telemetry) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := r.Context().Value(requestKey{}).(*request)
		state.ctx = r.Context()
		next.ServeHTTP(w, r)
		t.logRequest(r, state)
	})
}

func (t *Telemetry) logRequest(r *http.Request, state *request, extra ...slog.Attr) {
	level := slog.LevelInfo
	if state.status >= 500 {
		level = slog.LevelError
	}
	attrs := []slog.Attr{
		slog.String("method", r.Method), slog.String("route", r.Pattern),
		slog.Int("status", state.status), slog.Int64("duration_ms", time.Since(state.start).Milliseconds()),
	}
	t.Logger.LogAttrs(state.ctx, level, "request handled", append(attrs, extra...)...)
}

func (t *Telemetry) metrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		state := ctx.Value(requestKey{}).(*request)
		span := trace.SpanFromContext(ctx)
		method := attribute.String("http.request.method", r.Method)
		route := attribute.String("http.route", r.Pattern)
		span.SetAttributes(method, route)
		labels := metric.WithAttributes(method, route)
		t.active.Add(ctx, 1, labels)
		defer func() {
			t.active.Add(ctx, -1, labels)
			status := attribute.Int("http.response.status_code", state.status)
			span.SetAttributes(status)
			if state.status >= 500 {
				span.SetStatus(codes.Error, http.StatusText(state.status))
				span.SetAttributes(attribute.String("error.type", strconv.Itoa(state.status)))
			}
			t.duration.Record(ctx, time.Since(state.start).Seconds(), metric.WithAttributes(method, route, status))
		}()
		// Keep the initial 500 while unwinding a panic through metrics and tracing.
		next.ServeHTTP(w, r)
		state.status = state.result.status
		if state.status == 0 {
			state.status = http.StatusOK
		}
	})
}
