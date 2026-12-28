package telemetry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
)

type queryTracer struct {
	pgx      *otelpgx.Tracer
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

type (
	queryKey struct{}
	query    struct {
		start                 time.Time
		operation, collection string
	}
)

func newQueryTracer(tp trace.TracerProvider, duration metric.Float64Histogram) *queryTracer {
	// otelpgx 0.9 emits a millisecond histogram with the same name as the
	// required seconds histogram. Use its spans, but only one metric stream.
	tracer := otelpgx.NewTracer(
		otelpgx.WithTracerProvider(tp), otelpgx.WithMeterProvider(noop.NewMeterProvider()),
		otelpgx.WithTrimSQLInSpanName(), otelpgx.WithDisableSQLStatementInAttributes(),
	)
	return &queryTracer{pgx: tracer, tracer: tp.Tracer(service), duration: duration}
}

// Only accept known SQL verbs and schema identifiers, never SQL values.
func describeQuery(sql string) query {
	q := query{start: time.Now(), operation: "OTHER", collection: ""}
	fields := strings.Fields(strings.ToUpper(sql))
	if len(fields) == 0 {
		return q
	}
	switch fields[0] {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE":
		q.operation = fields[0]
	}
	for i, word := range fields {
		if i == 0 {
			continue
		}
		switch fields[i-1] {
		case "FROM", "INTO", "UPDATE":
			name, _, _ := strings.Cut(word, "(")
			switch name {
			case "TRIPS", "TRIP_STATUS_HISTORY", "TRIP_POSITIONS", "PROCESSED_COMMANDS", "OUTBOX_EVENTS":
				q.collection = strings.ToLower(name)
			}
			return q
		}
	}
	return q
}

func (t *queryTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	q := describeQuery(data.SQL)
	// otelpgx starts a span only with a recording parent. Background queries
	// (including gauge reads) may instead need a root client span.
	if trace.SpanFromContext(ctx).IsRecording() {
		ctx = t.pgx.TraceQueryStart(ctx, conn, data)
	} else {
		ctx, _ = t.tracer.Start(ctx, q.operation, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("db.system.name", "postgresql")))
	}
	span := trace.SpanFromContext(ctx)
	span.SetName(strings.TrimSpace(q.operation + " " + q.collection))
	span.SetAttributes(attribute.String("db.operation.name", q.operation), attribute.String("db.collection.name", q.collection))
	return context.WithValue(ctx, queryKey{}, q)
}

func (t *queryTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	q := ctx.Value(queryKey{}).(query)
	attrs := []attribute.KeyValue{attribute.String("db.operation.name", q.operation), attribute.String("db.collection.name", q.collection)}
	if data.Err != nil && !errors.Is(data.Err, pgx.ErrNoRows) {
		kind := fmt.Sprintf("%T", data.Err)
		var pgErr *pgconn.PgError
		if errors.As(data.Err, &pgErr) {
			kind = pgErr.Code
		}
		failure := attribute.String("error.type", kind)
		trace.SpanFromContext(ctx).SetAttributes(failure)
		attrs = append(attrs, failure)
	}
	t.duration.Record(ctx, time.Since(q.start).Seconds(), metric.WithAttributes(attrs...))
	t.pgx.TraceQueryEnd(ctx, conn, data)
}
