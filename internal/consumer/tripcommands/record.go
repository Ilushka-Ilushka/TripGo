package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

// Only fixed diagnostics may leave the handler boundary: database errors
// and panic values can contain private payloads or connection details.
func (c *Consumer) execute(ctx context.Context, cmd model.CreateTripCommand) (duplicate bool, err error) {
	defer func() {
		if recover() != nil {
			duplicate, err = false, errors.New("command handler panic")
		}
	}()
	duplicate, err = c.handler.Execute(ctx, cmd)
	switch {
	case err == nil:
		return duplicate, nil
	case errors.Is(err, trip.ErrDriverBusy):
		return false, trip.ErrDriverBusy
	case errors.Is(err, context.DeadlineExceeded):
		return false, context.DeadlineExceeded
	default:
		return false, errors.New("trip creation failed")
	}
}

func (c *Consumer) consume(ctx context.Context, client broker, r *kgo.Record) error {
	headers := propagation.MapCarrier{}
	for _, h := range r.Headers {
		switch key := strings.ToLower(h.Key); key {
		case "traceparent", "tracestate":
			headers.Set(key, string(h.Value))
		}
	}
	ctx = propagation.TraceContext{}.Extract(ctx, headers)
	ctx, span := c.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.destination.name", r.Topic)))
	defer span.End()
	cmd, err := decode(r.Key, r.Value)
	result, reason := "ok", "invalid_command"
	if err == nil {
		reason = "processing_failed"
		var duplicate bool
		duplicate, err = c.execute(ctx, cmd)
		if duplicate {
			result = "duplicate"
		}
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, reason)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.log.ErrorContext(ctx, "sending trip command to DLQ", "reason", reason, "error", err, "topic", r.Topic, "partition", r.Partition, "offset", r.Offset)
		if err = c.publisher.Publish(ctx, client, deadLetter(c.cfg.DLQTopic, r, reason, err)); err != nil {
			return fmt.Errorf("publish DLQ: %w", err)
		}
		result = "dlq"
	}
	c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	commit, cancel := context.WithTimeout(ctx, c.cfg.CommitTimeout)
	defer cancel()
	if err = client.CommitRecords(commit, r); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "offset commit failed")
		return fmt.Errorf("commit partition %d offset %d: %w", r.Partition, r.Offset, err)
	}
	return nil
}

func deadLetter(topic string, r *kgo.Record, reason string, err error) *kgo.Record {
	return &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: append(slices.Clone(r.Headers),
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(err.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(r.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(r.Partition), 10))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)}
}
