package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/metric"
)

func (t *Telemetry) instruments() error {
	meter := t.MeterProvider.Meter(service)
	created, e := meter.Int64Counter("tripgo.trips.created", metric.WithUnit("{trip}"))
	if e != nil {
		return fmt.Errorf("created counter: %w", e)
	}
	completed, e := meter.Int64Counter("tripgo.trips.completed", metric.WithUnit("{trip}"))
	if e != nil {
		return fmt.Errorf("completed counter: %w", e)
	}
	active, e := meter.Int64UpDownCounter("http.server.active_requests", metric.WithUnit("{request}"))
	if e != nil {
		return fmt.Errorf("active requests: %w", e)
	}
	opts := []metric.Float64HistogramOption{metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10)}
	duration, e := meter.Float64Histogram("http.server.request.duration", opts...)
	if e != nil {
		return fmt.Errorf("HTTP duration: %w", e)
	}
	db, e := meter.Float64Histogram("db.client.operation.duration", opts...)
	if e != nil {
		return fmt.Errorf("DB duration: %w", e)
	}
	t.created, t.completed = created, completed
	t.active, t.duration = active, duration
	t.DBTracer = newQueryTracer(t.TracerProvider, db)
	if err := t.outbox.initInstruments(meter); err != nil {
		return err
	}
	return t.positions.initInstruments(meter, opts)
}

func (t *Telemetry) TripCreated(ctx context.Context)   { t.created.Add(ctx, 1) }
func (t *Telemetry) TripCompleted(ctx context.Context) { t.completed.Add(ctx, 1) }

// RegisterActiveTrips reads the database at collection time, including trips
// from before the process started and those created by other instances.
func (t *Telemetry) RegisterActiveTrips(count func(context.Context) (int64, error)) error {
	_, err := t.MeterProvider.Meter(service).Int64ObservableGauge("tripgo.trips.active", metric.WithUnit("{trip}"), metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
		n, err := count(ctx)
		if err != nil {
			t.Logger.ErrorContext(ctx, "cannot count active trips", "error", err)
			return nil
		}
		o.Observe(n)
		return nil
	}))
	return err
}
