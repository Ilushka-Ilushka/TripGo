// Package outbox delivers durable trip events, one bounded transaction per poll.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/propagation"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Config struct {
	PollInterval, PublishTimeout, QueryTimeout time.Duration
	BatchSize                                  int
}

type Worker struct {
	cfg      Config
	repo     repository
	tx       txManager
	producer publisher
	retry    backoff
	metrics  metrics
	log      *slog.Logger
	start    sync.Once
	cancel   context.CancelFunc
	done     chan struct{}
}

func New(cfg Config, repo repository, tx txManager, producer publisher, retry backoff, meter metrics, log *slog.Logger) *Worker {
	return &Worker{cfg: cfg, repo: repo, tx: tx, producer: producer, retry: retry, metrics: meter, log: log, done: make(chan struct{})}
}

func (w *Worker) Start(ctx context.Context) {
	w.start.Do(func() {
		run, cancel := context.WithCancel(ctx)
		w.cancel = cancel
		go func() {
			defer close(w.done)
			ticker := time.NewTicker(w.cfg.PollInterval)
			defer ticker.Stop()
			w.run(run, ticker.C)
		}()
	})
}

func (w *Worker) run(ctx context.Context, ticks <-chan time.Time) {
	w.log.InfoContext(ctx, "outbox publisher started")
	defer w.log.InfoContext(ctx, "outbox publisher stopped")
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			if ctx.Err() != nil {
				return
			}
			if err := w.Poll(ctx); err != nil && ctx.Err() == nil {
				w.log.ErrorContext(ctx, "poll outbox", "error", err)
			}
		}
	}
}

// Every outstanding row is durable. Abort in-flight work rather than waiting
// for Kafka to recover; uncommitted deliveries may replay with the same ID.
func (w *Worker) Shutdown(ctx context.Context) error {
	w.start.Do(func() { close(w.done) })
	if w.cancel == nil {
		return nil
	}
	w.cancel()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("stop outbox: %w", ctx.Err())
	}
}

// Poll claims at most one head per aggregate. Locks live until commit, including
// while waiting for the broker acknowledgement. No locks span poll intervals.
func (w *Worker) Poll(ctx context.Context) error {
	age, err := w.repo.OldestAge(ctx)
	if err == nil {
		w.metrics.OutboxAge(ctx, age)
	} else if ctx.Err() == nil {
		w.log.WarnContext(ctx, "measure oldest outbox event", "error", err)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var results []string
	err = w.tx.Do(ctx, func(ctx context.Context) error {
		batch, err := w.repo.Claim(ctx, w.cfg.BatchSize)
		if err != nil {
			return fmt.Errorf("claim batch: %w", err)
		}
		results = make([]string, 0, len(batch))
		for _, entry := range batch {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Reserve a query each for marking the last delivery and committing.
			// Remaining rows are released, untouched, at commit.
			budget := w.cfg.PublishTimeout
			if end, ok := ctx.Deadline(); ok {
				budget = min(budget, time.Until(end)-2*w.cfg.QueryTimeout)
			}
			if budget <= 0 {
				break
			}
			result, err := w.deliver(ctx, entry, budget)
			if err != nil {
				return fmt.Errorf("record delivery %s: %w", entry.Event.EventID, err)
			}
			results = append(results, result)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("outbox transaction: %w", err)
	}
	for _, result := range results {
		w.metrics.OutboxPublished(ctx, result)
	}
	return nil
}

func (w *Worker) deliver(ctx context.Context, entry model.OutboxEvent, budget time.Duration) (string, error) {
	headers := propagation.MapCarrier{"traceparent": entry.TraceParent, "tracestate": entry.TraceState}
	ctx = propagation.TraceContext{}.Extract(ctx, headers)
	attempt, cancel := context.WithTimeout(ctx, budget)
	err := w.producer.PublishCompleted(attempt, entry.Event)
	cancel()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err == nil {
		return "ok", w.repo.MarkPublished(ctx, entry.Event.EventID)
	}
	// Transport errors can include credentials or internal endpoints. Store a
	// bounded diagnostic; the producer owns detailed error logging.
	reason := "broker publication failed"
	if errors.Is(err, context.DeadlineExceeded) {
		reason = "broker acknowledgement timeout"
	}
	return "error", w.repo.Postpone(ctx, entry.Event.EventID, reason, w.retry.Delay(entry.Attempts))
}
