package positions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type Config struct {
	CheckInterval, StaleAfter, RequestTimeout time.Duration
	Workers, QueueSize, BatchSize             int
}

type Pool struct {
	cfg       Config
	repo      repository
	gateway   gateway
	metrics   metrics
	tracer    trace.Tracer
	log       *slog.Logger
	queue     *queue
	newTicker func(time.Duration) ticker

	start                    sync.Once
	stopScanner, stopWorkers context.CancelFunc
	done                     chan struct{}
}

func New(cfg Config, repo repository, gateway gateway, metrics metrics, tracer trace.Tracer, log *slog.Logger) *Pool {
	return &Pool{
		cfg: cfg, repo: repo, gateway: gateway, metrics: metrics, tracer: tracer, log: log,
		queue: newQueue(cfg.QueueSize), done: make(chan struct{}),
		newTicker: func(d time.Duration) ticker { return clockTicker{time.NewTicker(d)} },
	}
}

// Start uses the application lifetime context, not an HTTP request context.
// Cancel it for a hard stop; Shutdown allows already accepted work to finish.
func (p *Pool) Start(ctx context.Context) {
	p.start.Do(func() {
		scanCtx, stopScanner := context.WithCancel(ctx)
		workCtx, stopWorkers := context.WithCancel(ctx)
		p.stopScanner, p.stopWorkers = stopScanner, stopWorkers
		var workers sync.WaitGroup
		workers.Add(p.cfg.Workers)
		p.log.InfoContext(ctx, "position workers started", "workers", p.cfg.Workers)
		for range p.cfg.Workers {
			go func() {
				defer workers.Done()
				p.work(workCtx)
			}()
		}
		go func() {
			p.log.InfoContext(ctx, "position scanner started", "interval", p.cfg.CheckInterval)
			p.scan(scanCtx)
			p.log.InfoContext(ctx, "position scanner stopped")
			p.queue.close()
			workers.Wait()
			stopWorkers()
			p.log.InfoContext(ctx, "position workers stopped")
			close(p.done)
		}()
	})
}

func (p *Pool) Shutdown(ctx context.Context) error {
	p.start.Do(func() { close(p.done) }) // Shutdown before Start
	if p.stopScanner == nil {
		return nil
	}
	p.stopScanner()
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.stopWorkers()
		<-p.done
		return fmt.Errorf("drain position workers: %w", ctx.Err())
	}
}

func (p *Pool) work(ctx context.Context) {
	for {
		taskCtx, t := p.queue.take(ctx)
		if t == nil {
			return
		}
		p.process(taskCtx, t)
	}
}

func (p *Pool) process(ctx context.Context, t *task) {
	defer p.queue.finish(t)
	if ctx.Err() != nil {
		p.metrics.PositionRequest(ctx, "cancelled", 0)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, p.cfg.RequestTimeout)
	defer cancel()
	ctx, span := p.tracer.Start(ctx, "positions.request", trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: t.scan}))
	defer span.End()
	start := time.Now()
	result := "success"
	defer func() {
		elapsed := time.Since(start)
		if recovered := recover(); recovered != nil {
			result = "error"
			span.SetStatus(codes.Error, "worker panic")
			p.log.ErrorContext(ctx, "position worker panic", "trip_id", t.trip.TripID,
				"panic_type", fmt.Sprintf("%T", recovered), "stack", string(debug.Stack()))
		}
		p.metrics.PositionRequest(ctx, result, elapsed)
	}()
	if err := p.gateway.RequestPosition(ctx, t.trip); err != nil {
		if errors.Is(err, context.Canceled) {
			result = "cancelled"
			return
		}
		result = "error"
		span.RecordError(err)
		span.SetStatus(codes.Error, "push failed")
		p.log.WarnContext(ctx, "request position failed", "trip_id", t.trip.TripID, "error", err)
	}
}
