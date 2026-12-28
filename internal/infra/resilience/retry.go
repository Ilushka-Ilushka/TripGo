// Package resilience bounds outbound calls within the caller's task deadline.
package resilience

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	MaxAttempts        int
	Initial, Max       time.Duration
	Multiplier, Jitter float64
}

type Decision struct {
	Retry         bool
	RetryAfter    time.Duration
	HasRetryAfter bool // distinguish an explicit zero from no hint
}

type Clock interface {
	Now() time.Time
	Wait(context.Context, time.Duration) error
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

func (wallClock) Wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type Retry struct {
	cfg      Config
	clock    Clock
	random   func() float64
	attempts metric.Int64Counter
	log      *slog.Logger
}

func New(cfg Config, meter metric.Meter, log *slog.Logger) (*Retry, error) {
	return NewWithClock(cfg, meter, log, wallClock{})
}

func NewWithClock(cfg Config, meter metric.Meter, log *slog.Logger, clock Clock) (*Retry, error) {
	if cfg.MaxAttempts < 1 || cfg.Initial <= 0 || cfg.Max < cfg.Initial || !(cfg.Multiplier >= 1 && cfg.Multiplier <= math.MaxFloat64) || !(cfg.Jitter >= 0 && cfg.Jitter <= 1) {
		return nil, errors.New("invalid retry configuration")
	}
	attempts, err := meter.Int64Counter("tripgo.retry.attempts", metric.WithUnit("1"))
	if err != nil {
		return nil, fmt.Errorf("retry counter: %w", err)
	}
	return &Retry{cfg: cfg, clock: clock, random: rand.Float64, attempts: attempts, log: log}, nil
}

// Delay takes a zero-based retry index. Clamp before conversion to avoid
// overflowing time.Duration even for an indefinitely failing outbox entry.
func (r *Retry) Delay(retryIndex int) time.Duration {
	cfg := r.cfg
	base := min(float64(cfg.Max), float64(cfg.Initial)*math.Pow(cfg.Multiplier, float64(max(0, retryIndex))))
	delay := base * (1 + cfg.Jitter*(2*r.random()-1))
	if delay >= float64(cfg.Max) {
		return cfg.Max
	}
	return time.Duration(delay)
}

// Do includes the first call in MaxAttempts. The caller owns the overall
// deadline; every attempt inherits it and gets a shorter local limit.
func (r *Retry) Do(ctx context.Context, operation string, attemptTimeout time.Duration, classify func(error) Decision, call func(context.Context) error) error {
	if attemptTimeout <= 0 {
		return errors.New("attempt timeout must be positive")
	}
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := invoke(ctx, attemptTimeout, call)
		if err == nil {
			r.record(ctx, operation, "success")
			return nil
		}
		decision := classify(err)
		delay := decision.RetryAfter
		if !decision.HasRetryAfter {
			delay = r.Delay(attempt - 1)
		}
		deadline, limited := ctx.Deadline()
		if !decision.Retry || attempt >= r.cfg.MaxAttempts || ctx.Err() != nil || (limited && !r.clock.Now().Add(delay).Before(deadline)) {
			r.record(ctx, operation, "exhausted")
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		r.record(ctx, operation, "retry")
		r.log.WarnContext(ctx, "retrying outbound call", "operation", operation, "attempt", attempt+1, "delay", delay)
		if err := r.clock.Wait(ctx, delay); err != nil {
			return fmt.Errorf("retry wait: %w", err)
		}
	}
}

func invoke(ctx context.Context, timeout time.Duration, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return call(ctx)
}

func (r *Retry) record(ctx context.Context, operation, outcome string) {
	r.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)))
}
