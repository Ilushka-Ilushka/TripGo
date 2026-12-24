package positions

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type clockTicker struct{ *time.Ticker }

func (t clockTicker) Ticks() <-chan time.Time { return t.C }

func (p *Pool) scan(ctx context.Context) {
	ticks := p.newTicker(p.cfg.CheckInterval)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.Ticks():
			p.check(ctx)
		}
	}
}

func (p *Pool) check(ctx context.Context) {
	ctx, span := p.tracer.Start(ctx, "positions.scan")
	defer span.End()
	rows := 0
	defer func() { p.metrics.RowsRead(ctx, rows) }()
	endScan := p.queue.beginScan()
	defer endScan()

	var after *model.StaleTrip
	for ctx.Err() == nil {
		batch, err := p.repo.ListStale(ctx, p.cfg.StaleAfter, after, p.cfg.BatchSize)
		if err != nil {
			if ctx.Err() == nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, "list stale trips")
				p.log.ErrorContext(ctx, "list stale trips", "error", err)
			}
			return
		}
		rows += len(batch)
		for _, trip := range batch {
			if ctx.Err() != nil || !p.enqueue(ctx, trip) {
				return
			}
		}
		if len(batch) < p.cfg.BatchSize || p.QueueSize() == p.cfg.QueueSize {
			return
		}
		after = &batch[len(batch)-1]
	}
}

func (p *Pool) enqueue(ctx context.Context, trip model.StaleTrip) bool {
	result, dropped := p.queue.offer(&task{trip: trip, scan: trace.SpanContextFromContext(ctx)})
	if result != "" {
		p.metrics.StaleCheck(ctx, result)
	}
	if dropped == nil {
		return true
	}
	if result == "queued" {
		p.metrics.StaleCheck(ctx, "dropped")
	}
	p.log.WarnContext(ctx, "position queue full", "trip_id", dropped.trip.TripID)
	return false
}
