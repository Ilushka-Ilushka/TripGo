package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type outboxMetrics struct {
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func (m *outboxMetrics) initInstruments(meter metric.Meter) error {
	var err error
	m.published, err = meter.Int64Counter("tripgo.outbox.published", metric.WithUnit("{event}"))
	if err != nil {
		return fmt.Errorf("outbox publication counter: %w", err)
	}
	m.age, err = meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 300, 900, 3600))
	if err != nil {
		return fmt.Errorf("outbox age histogram: %w", err)
	}
	return nil
}

func (t *Telemetry) OutboxPublished(ctx context.Context, result string) {
	t.outbox.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (t *Telemetry) OutboxAge(ctx context.Context, age time.Duration) {
	t.outbox.age.Record(ctx, max(age, 0).Seconds())
}

func (t *Telemetry) RegisterOutboxPending(count func(context.Context) (int64, error)) error {
	observe := func(ctx context.Context, observer metric.Int64Observer) error {
		// The SDK also collects during shutdown. Respect its deadline and
		// bound pool waits so a slow query cannot stall the entire export.
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		n, err := count(ctx)
		if err != nil {
			t.Logger.WarnContext(ctx, "cannot count pending outbox events", "error", err)
			return nil // Missing data is not an empty outbox.
		}
		observer.Observe(n)
		return nil
	}
	_, err := t.MeterProvider.Meter(service).Int64ObservableGauge("tripgo.outbox.pending",
		metric.WithUnit("{event}"), metric.WithInt64Callback(observe))
	return err
}
