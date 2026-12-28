package resilience

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Bucket is shared across all push workers and all attempts. Refill on
// demand so an idle client needs neither a ticker nor a background goroutine.
type Bucket struct {
	mu                 sync.Mutex
	tokens, burst, rps float64
	last               time.Time
	now                func() time.Time
	decisions          metric.Int64Counter
	log                *slog.Logger
}

func NewBucket(rps float64, burst int, meter metric.Meter, log *slog.Logger) (*Bucket, error) {
	if !(rps > 0 && rps <= math.MaxFloat64) || burst < 1 {
		return nil, errors.New("invalid token bucket configuration")
	}
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions", metric.WithUnit("1"))
	if err != nil {
		return nil, fmt.Errorf("rate limit counter: %w", err)
	}
	return &Bucket{tokens: float64(burst), burst: float64(burst), rps: rps, now: time.Now, decisions: decisions, log: log}, nil
}

// Allow rejects immediately: workers should not queue twice. A stale trip
// is eligible again on the next scan.
func (b *Bucket) Allow(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	allowed := b.take()
	result := "allowed"
	if !allowed {
		result = "throttled"
		b.log.WarnContext(ctx, "push rate limit reached")
	}
	b.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", "push"), attribute.String("result", result)))
	return allowed
}

func (b *Bucket) take() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if now.After(b.last) {
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rps)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
