package resilience

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fakeClock struct {
	now    time.Time
	waits  []time.Duration
	onWait func()
}

func (c *fakeClock) Now() time.Time { return c.now }
func (c *fakeClock) Wait(ctx context.Context, d time.Duration) error {
	c.waits = append(c.waits, d)
	c.now = c.now.Add(d)
	if c.onWait != nil {
		c.onWait()
	}
	return ctx.Err()
}

func config() Config {
	return Config{MaxAttempts: 5, Initial: 100 * time.Millisecond, Max: 350 * time.Millisecond, Multiplier: 2}
}

func testRetry(t *testing.T) (*Retry, *fakeClock) {
	t.Helper()
	clock := &fakeClock{now: time.Now()}
	r, err := NewWithClock(config(), noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler), clock)
	if err != nil {
		t.Fatal(err)
	}
	return r, clock
}

func transient(error) Decision { return Decision{Retry: true} }

func TestExponentialBackoffAndJitter(t *testing.T) {
	r, clock := testRetry(t)
	calls := 0
	err := r.Do(t.Context(), "push", time.Second, transient, func(ctx context.Context) error {
		calls++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > time.Second {
			t.Error("attempt timeout missing")
		}
		return context.DeadlineExceeded
	})
	expected := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 350 * time.Millisecond, 350 * time.Millisecond}
	if !errors.Is(err, context.DeadlineExceeded) || calls != 5 || !slices.Equal(clock.waits, expected) {
		t.Fatalf("calls %d waits %v error %v", calls, clock.waits, err)
	}
	r.cfg.Jitter = 0.2
	for _, tc := range []struct {
		random float64
		want   time.Duration
	}{{0, 80 * time.Millisecond}, {0.5, 100 * time.Millisecond}, {1, 120 * time.Millisecond}} {
		r.random = func() float64 { return tc.random }
		if got := r.Delay(0); got != tc.want {
			t.Errorf("jitter: got %v want %v", got, tc.want)
		}
		if got := r.Delay(math.MaxInt); got > r.cfg.Max || got < 280*time.Millisecond {
			t.Errorf("capped delay: %v", got)
		}
	}
}

func TestRetryAfterAndDeadline(t *testing.T) {
	r, clock := testRetry(t)
	ctx, cancel := context.WithDeadline(t.Context(), clock.now.Add(3*time.Second))
	defer cancel()
	calls := 0
	rejected := errors.New("429")
	err := r.Do(ctx, "push", time.Minute, func(error) Decision { return HTTPStatus(429, "2", clock.Now()) }, func(attempt context.Context) error {
		calls++
		total, _ := ctx.Deadline()
		perCall, _ := attempt.Deadline()
		if !perCall.Equal(total) {
			t.Error("attempt escaped task deadline")
		}
		return rejected
	})
	if !errors.Is(err, rejected) || calls != 2 || !slices.Equal(clock.waits, []time.Duration{2 * time.Second}) {
		t.Fatalf("waits %v calls %d err %v", clock.waits, calls, err)
	}
}

func TestCancellationDuringWait(t *testing.T) {
	r, clock := testRetry(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clock.onWait = cancel
	calls := 0
	err := r.Do(ctx, "kafka", time.Second, transient, func(context.Context) error { calls++; return context.DeadlineExceeded })
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	if err = (wallClock{}).Wait(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestHTTPClassification(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	for _, tc := range []struct {
		status int
		raw    string
		want   Decision
	}{
		{400, "2", Decision{}},
		{401, "", Decision{}},
		{404, "", Decision{}},
		{500, "", Decision{Retry: true}},
		{503, "bad", Decision{Retry: true}},
		{429, "0", Decision{Retry: true, HasRetryAfter: true}},
		{429, now.Add(time.Minute).Format(http.TimeFormat), Decision{Retry: true, HasRetryAfter: true, RetryAfter: time.Minute}},
	} {
		if got := HTTPStatus(tc.status, tc.raw, now); got != tc.want {
			t.Errorf("%d %s: %+v", tc.status, tc.raw, got)
		}
	}
}

func TestBucketBurstAndTenPerSecond(t *testing.T) {
	b, err := NewBucket(10, 4, noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	b.now = func() time.Time { return now }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if b.Allow(ctx) {
		t.Fatal("accepted cancelled request")
	}
	for range 4 {
		if !b.Allow(t.Context()) {
			t.Fatal("initial burst unavailable")
		}
	}
	if b.Allow(t.Context()) {
		t.Fatal("overflow accepted")
	}
	passed := 0
	for range 20 {
		now = now.Add(50 * time.Millisecond)
		if b.Allow(t.Context()) {
			passed++
		}
	}
	if passed != 10 {
		t.Fatalf("allowed %d", passed)
	}
	now = now.Add(time.Hour)
	for range 4 {
		if !b.Allow(t.Context()) {
			t.Fatal("refill failed")
		}
	}
	if b.Allow(t.Context()) {
		t.Fatal("refill exceeded burst")
	}
}

func TestConcurrentBucketAndMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	log := slog.New(slog.DiscardHandler)
	b, err := NewBucket(10, 20, meter, log)
	if err != nil {
		t.Fatal(err)
	}
	b.now = func() time.Time { return time.Unix(1, 0) }
	var workers sync.WaitGroup
	var passed atomic.Int64
	start := make(chan struct{})
	for range 100 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			if b.Allow(t.Context()) {
				passed.Add(1)
			}
		}()
	}
	close(start)
	workers.Wait()
	if n := passed.Load(); n != 20 {
		t.Fatalf("concurrent burst %d", n)
	}
	clock := &fakeClock{}
	r, err := NewWithClock(config(), meter, log, clock)
	if err != nil {
		t.Fatal(err)
	}
	err = r.Do(t.Context(), "kafka", time.Second, transient, func(context.Context) error {
		if len(clock.waits) == 0 {
			return context.DeadlineExceeded
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	permanent := errors.New("invalid")
	err = r.Do(t.Context(), "kafka", time.Second, func(error) Decision { return Decision{} }, func(context.Context) error { return permanent })
	if !errors.Is(err, permanent) || len(clock.waits) != 1 {
		t.Fatal("permanent error retried")
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	assertCounter(t, data, "tripgo.ratelimit.decisions", "push", "result", map[string]int64{"allowed": 20, "throttled": 80})
	assertCounter(t, data, "tripgo.retry.attempts", "kafka", "outcome", map[string]int64{"retry": 1, "success": 1, "exhausted": 1})
}

func assertCounter(t *testing.T, data metricdata.ResourceMetrics, name, op, dimension string, want map[string]int64) {
	t.Helper()
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				operation, _ := point.Attributes.Value(attribute.Key("operation"))
				result, _ := point.Attributes.Value(attribute.Key(dimension))
				if operation.AsString() != op || point.Attributes.Len() != 2 || point.Value != want[result.AsString()] {
					t.Fatalf("unexpected %s sample: %v", name, point)
				}
				delete(want, result.AsString())
			}
		}
	}
	if len(want) != 0 {
		t.Errorf("missing %s samples %v", name, want)
	}
}

func TestInvalidConfig(t *testing.T) {
	meter := noop.NewMeterProvider().Meter("test")
	cfg := config()
	cfg.Jitter = math.NaN()
	if _, err := New(cfg, meter, slog.Default()); err == nil {
		t.Error("accepted NaN jitter")
	}
	if _, err := NewBucket(math.Inf(1), 1, meter, slog.Default()); err == nil {
		t.Error("accepted infinite rate")
	}
}
