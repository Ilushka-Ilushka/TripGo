package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type positionMetrics struct {
	saved, checks, requests metric.Int64Counter
	rows                    metric.Int64Histogram
	duration                metric.Float64Histogram
}

func (p *positionMetrics) initInstruments(meter metric.Meter, seconds []metric.Float64HistogramOption) error {
	var err error
	p.saved, err = meter.Int64Counter("tripgo.positions.saved", metric.WithUnit("{position}"))
	if err != nil {
		return fmt.Errorf("saved positions: %w", err)
	}
	p.checks, err = meter.Int64Counter("tripgo.stale_checks", metric.WithUnit("{check}"))
	if err != nil {
		return fmt.Errorf("stale checks: %w", err)
	}
	p.requests, err = meter.Int64Counter("tripgo.position_requests", metric.WithUnit("{request}"))
	if err != nil {
		return fmt.Errorf("position requests: %w", err)
	}
	p.rows, err = meter.Int64Histogram("tripgo.stale_checks.rows_read", metric.WithUnit("{row}"),
		metric.WithExplicitBucketBoundaries(0, 1, 10, 25, 50, 100, 200, 500, 1000, 5000, 10000, 50000))
	if err != nil {
		return fmt.Errorf("rows read per scan: %w", err)
	}
	p.duration, err = meter.Float64Histogram("tripgo.position_requests.duration", seconds...)
	if err != nil {
		return fmt.Errorf("position request duration: %w", err)
	}
	return nil
}

func (t *Telemetry) PositionSaved(ctx context.Context) {
	t.positions.saved.Add(ctx, 1)
}

func (t *Telemetry) StaleCheck(ctx context.Context, result string) {
	t.positions.checks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// RowsRead records one observation per tick, including ticks with no matches.
func (t *Telemetry) RowsRead(ctx context.Context, n int) {
	t.positions.rows.Record(ctx, int64(n))
}

func (t *Telemetry) PositionRequest(ctx context.Context, result string, elapsed time.Duration) {
	labels := metric.WithAttributes(attribute.String("result", result))
	t.positions.requests.Add(ctx, 1, labels)
	// Cancelled queued work counts as an outcome, not a zero-latency RPC.
	if elapsed > 0 {
		t.positions.duration.Record(ctx, elapsed.Seconds(), labels)
	}
}

func (t *Telemetry) RegisterPositionGauges(queue, active func() int) error {
	meter := t.MeterProvider.Meter(service)
	depth, err := meter.Int64ObservableGauge("tripgo.position_requests.queue.size", metric.WithUnit("{request}"))
	if err != nil {
		return fmt.Errorf("position queue size: %w", err)
	}
	busy, err := meter.Int64ObservableGauge("tripgo.position_requests.workers.active", metric.WithUnit("{worker}"))
	if err != nil {
		return fmt.Errorf("active position workers: %w", err)
	}
	_, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		observer.ObserveInt64(depth, int64(queue()))
		observer.ObserveInt64(busy, int64(active()))
		return nil
	}, depth, busy)
	return err
}
