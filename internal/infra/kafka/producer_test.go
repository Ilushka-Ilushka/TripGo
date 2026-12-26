package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type senderFunc func(context.Context, *kgo.Record, func(*kgo.Record, error))

func (f senderFunc) Produce(ctx context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
	f(ctx, r, ack)
}

func TestPublishCompleted(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test")
	var logs bytes.Buffer
	p, err := NewProducer(Config{Brokers: []string{"127.0.0.1:1"}, EventsTopic: "trip.events.v1", PublishTimeout: time.Second}, slog.New(slog.NewJSONHandler(&logs, nil)), tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := p.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	now := time.Now().UTC()
	event := model.TripCompletedEvent{EventID: uuid.New(), EventType: "trip.completed", TripID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 123, StartedAt: now.Add(-time.Hour), FinishedAt: now, OccurredAt: now}
	ctx, span := tracer.Start(t.Context(), "finish")
	defer span.End()
	var record *kgo.Record
	var sendErr error
	send := senderFunc(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) { record = r; ack(r, sendErr) })
	if err = p.publish(ctx, send, event); err != nil {
		t.Fatal(err)
	}
	var got model.TripCompletedEvent
	if err = json.Unmarshal(record.Value, &got); err != nil || got != event || string(record.Key) != event.TripID.String() || record.Topic != "trip.events.v1" {
		t.Fatalf("unexpected record: %+v, %v", record, err)
	}
	headers := propagation.MapCarrier{}
	for _, h := range record.Headers {
		headers.Set(h.Key, string(h.Value))
	}
	if headers.Get("event_type") != "trip.completed" || headers.Get("event_id") != event.EventID.String() || headers.Get("content-type") != "application/json" {
		t.Fatal(headers)
	}
	remote := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(t.Context(), headers))
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "publish" || spans[0].Parent().SpanID() != span.SpanContext().SpanID() || remote.SpanID() != spans[0].SpanContext().SpanID() {
		t.Fatal("wrong publication context")
	}
	sendErr = errors.New("offline")
	if err = p.publish(ctx, send, event); !errors.Is(err, sendErr) || !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("publish failure: %v, %s", err, &logs)
	}
	var data metricdata.ResourceMetrics
	if err = reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	results := map[string]int64{}
	var count uint64
	for _, m := range data.ScopeMetrics[0].Metrics {
		switch m.Name {
		case "tripgo.events.published":
			for _, pt := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := pt.Attributes.Value("result")
				results[result.AsString()] = pt.Value
			}
		case "messaging.publish.duration":
			count = m.Data.(metricdata.Histogram[float64]).DataPoints[0].Count
		}
	}
	if results["ok"] != 1 || results["error"] != 1 || count != 2 {
		t.Fatalf("counters=%v durations=%d", results, count)
	}
}
