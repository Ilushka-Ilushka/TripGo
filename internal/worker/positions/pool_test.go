package positions

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fixture struct {
	*Pool
	store *Mockrepository
	push  *Mockgateway
	stats *Mockmetrics
	ticks chan time.Time
	logs  bytes.Buffer
}

func setup(t *testing.T, workers, size int) *fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := &fixture{store: NewMockrepository(ctrl), push: NewMockgateway(ctrl), stats: NewMockmetrics(ctrl), ticks: make(chan time.Time, 2)}
	cfg := Config{CheckInterval: 30 * time.Second, StaleAfter: time.Minute, RequestTimeout: 10 * time.Second, QueueSize: size, Workers: workers, BatchSize: 100}
	f.Pool = New(cfg, f.store, f.push, f.stats, noop.Tracer{}, slog.New(slog.NewJSONHandler(&f.logs, nil)))
	clock := NewMockticker(ctrl)
	clock.EXPECT().Ticks().Return(f.ticks).AnyTimes()
	clock.EXPECT().Stop().MaxTimes(1)
	f.newTicker = func(interval time.Duration) ticker {
		if interval != cfg.CheckInterval {
			t.Errorf("interval: %v", interval)
		}
		return clock
	}
	return f
}

func stale(n int) model.StaleTrip {
	return model.StaleTrip{TripID: uuid.New(), DriverID: uuid.New(), LastSeenAt: time.Unix(int64(n), 0)}
}

func wait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for worker")
	}
}

func (f *fixture) drain(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := f.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if f.QueueSize() != 0 || f.Active() != 0 || len(f.queue.tracked) != 0 {
		t.Fatal("unfinished tasks after shutdown")
	}
}

func TestBatchesAndBackpressure(t *testing.T) {
	trips := make([]model.StaleTrip, 250)
	for i := range trips {
		trips[i] = stale(1)
	}
	for _, tc := range []struct {
		name       string
		size, rows int
	}{{"all", 250, 250}, {"stop at first drop", 50, 100}} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t, 1, tc.size)
			f.store.EXPECT().ListStale(gomock.Any(), time.Minute, nil, 100).Return(trips[:100], nil)
			if tc.size == 250 {
				f.store.EXPECT().ListStale(gomock.Any(), time.Minute, &trips[99], 100).Return(trips[100:200], nil)
				f.store.EXPECT().ListStale(gomock.Any(), time.Minute, &trips[199], 100).Return(trips[200:], nil)
			} else {
				f.stats.EXPECT().StaleCheck(gomock.Any(), "dropped")
			}
			f.stats.EXPECT().StaleCheck(gomock.Any(), "queued").Times(tc.size)
			f.stats.EXPECT().RowsRead(gomock.Any(), tc.rows)
			f.check(t.Context())
			if f.QueueSize() != tc.size {
				t.Fatalf("queued: %d", f.QueueSize())
			}
			if tc.size < tc.rows && !strings.Contains(f.logs.String(), "WARN") {
				t.Error("missing overflow warning")
			}
		})
	}
}

func TestPriorityEvictionAndPendingCancellation(t *testing.T) {
	f := setup(t, 1, 3)
	ctx := t.Context()
	a, b, c, d, e := stale(1), stale(2), stale(3), stale(4), stale(5)
	f.stats.EXPECT().StaleCheck(gomock.Any(), "queued").Times(5)
	f.stats.EXPECT().StaleCheck(gomock.Any(), "dropped").Times(2)
	f.stats.EXPECT().PositionRequest(gomock.Any(), "cancelled", time.Duration(0))
	f.stats.EXPECT().PositionRequest(gomock.Any(), "success", gomock.Any()).Times(3)
	for _, trip := range []model.StaleTrip{c, d, b, a, e} {
		f.enqueue(ctx, trip)
	}
	f.Cancel(ctx, b.TripID)
	if f.QueueSize() != 2 {
		t.Fatal("cancellation did not free a queue slot")
	}
	f.enqueue(ctx, d)
	gomock.InOrder(f.push.EXPECT().RequestPosition(gomock.Any(), a), f.push.EXPECT().RequestPosition(gomock.Any(), c), f.push.EXPECT().RequestPosition(gomock.Any(), d))
	f.Start(ctx)
	f.drain(t)
}

func TestCancelDuringScan(t *testing.T) {
	f := setup(t, 1, 2)
	trip := stale(1)
	f.store.EXPECT().ListStale(gomock.Any(), time.Minute, nil, 100).Do(func(ctx context.Context, _ time.Duration, _ *model.StaleTrip, _ int) {
		f.Cancel(ctx, trip.TripID)
	}).Return([]model.StaleTrip{trip}, nil)
	f.stats.EXPECT().RowsRead(gomock.Any(), 1)
	f.check(t.Context())
	if f.QueueSize() != 0 {
		t.Fatal("enqueued stale snapshot")
	}
	f.stats.EXPECT().StaleCheck(gomock.Any(), "queued")
	f.enqueue(t.Context(), trip)
	if f.QueueSize() != 1 {
		t.Fatal("invalidation outlived scan")
	}
}

func TestTickDeduplicatesWhileRPCCancellationPending(t *testing.T) {
	f := setup(t, 1, 3)
	a, b := stale(1), stale(2)
	f.store.EXPECT().ListStale(gomock.Any(), time.Minute, nil, 100).Return([]model.StaleTrip{a, b}, nil).Times(2)
	f.stats.EXPECT().StaleCheck(gomock.Any(), "queued").Times(2)
	f.stats.EXPECT().StaleCheck(gomock.Any(), "duplicate").Times(2)
	scanned := make(chan struct{}, 2)
	f.stats.EXPECT().RowsRead(gomock.Any(), 2).Do(func(context.Context, int) { scanned <- struct{}{} }).Times(2)
	f.stats.EXPECT().PositionRequest(gomock.Any(), "cancelled", gomock.Any()).Times(2)
	started, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	f.push.EXPECT().RequestPosition(gomock.Any(), a).DoAndReturn(func(ctx context.Context, _ model.StaleTrip) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-release
		return ctx.Err()
	})
	defer close(release)
	f.Start(t.Context())
	f.ticks <- time.Now()
	wait(t, scanned)
	wait(t, started)
	f.Cancel(t.Context(), a.TripID)
	wait(t, cancelled)
	f.ticks <- time.Now()
	wait(t, scanned)
	f.Cancel(t.Context(), b.TripID)
	release <- struct{}{}
	f.drain(t)
}

func TestWorkersAndGracefulDrain(t *testing.T) {
	const count = 20
	f := setup(t, 3, count)
	started, release := make(chan struct{}, count), make(chan struct{})
	f.stats.EXPECT().StaleCheck(gomock.Any(), "queued").Times(count)
	f.stats.EXPECT().PositionRequest(gomock.Any(), "success", gomock.Any()).Times(count)
	f.push.EXPECT().RequestPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ model.StaleTrip) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("missing request deadline")
		}
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}).Times(count)
	for i := range count {
		f.enqueue(t.Context(), stale(i))
	}
	f.Start(t.Context())
	for range f.cfg.Workers {
		wait(t, started)
	}
	if f.Active() != 3 || f.QueueSize() != count-3 {
		t.Error("unexpected concurrency")
	}
	close(release)
	f.drain(t)
}

func TestWorkerSurvivesPanicAndError(t *testing.T) {
	f := setup(t, 1, 3)
	a, b, c := stale(1), stale(2), stale(3)
	f.stats.EXPECT().StaleCheck(gomock.Any(), "queued").Times(3)
	f.stats.EXPECT().PositionRequest(gomock.Any(), "error", gomock.Any()).Times(2)
	f.stats.EXPECT().PositionRequest(gomock.Any(), "success", gomock.Any())
	f.push.EXPECT().RequestPosition(gomock.Any(), a).Do(func(context.Context, model.StaleTrip) { panic("private value") })
	f.push.EXPECT().RequestPosition(gomock.Any(), b).Return(errors.New("unavailable"))
	f.push.EXPECT().RequestPosition(gomock.Any(), c)
	for _, trip := range []model.StaleTrip{a, b, c} {
		f.enqueue(t.Context(), trip)
	}
	f.Start(t.Context())
	f.drain(t)
	if !strings.Contains(f.logs.String(), "stack") || strings.Contains(f.logs.String(), "private value") {
		t.Error("missing stack or leaked panic value")
	}
}

func TestForcedStop(t *testing.T) {
	for _, name := range []string{"parent cancellation", "shutdown deadline"} {
		t.Run(name, func(t *testing.T) {
			f := setup(t, 1, 2)
			started := make(chan struct{})
			f.push.EXPECT().RequestPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ model.StaleTrip) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			})
			f.stats.EXPECT().StaleCheck(gomock.Any(), "queued").Times(2)
			f.stats.EXPECT().PositionRequest(gomock.Any(), "cancelled", gomock.Any())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f.enqueue(ctx, stale(1))
			f.enqueue(ctx, stale(2))
			f.Start(ctx)
			wait(t, started)
			if name == "parent cancellation" {
				cancel()
				wait(t, f.done)
			} else {
				expired, stop := context.WithDeadline(ctx, time.Now())
				defer stop()
				if err := f.Shutdown(expired); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("shutdown: %v", err)
				}
			}
			f.drain(t)
		})
	}
}

func TestWorkerTraceLinksScan(t *testing.T) {
	f := setup(t, 1, 1)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	f.tracer = provider.Tracer("test")
	trip := stale(1)
	f.store.EXPECT().ListStale(gomock.Any(), time.Minute, nil, 100).Return([]model.StaleTrip{trip}, nil)
	f.stats.EXPECT().StaleCheck(gomock.Any(), "queued")
	f.stats.EXPECT().RowsRead(gomock.Any(), 1)
	f.stats.EXPECT().PositionRequest(gomock.Any(), "success", gomock.Any())
	f.push.EXPECT().RequestPosition(gomock.Any(), trip)
	f.check(t.Context())
	f.Start(t.Context())
	f.drain(t)
	spans := recorder.Ended()
	if len(spans) != 2 || spans[1].Parent().IsValid() || len(spans[1].Links()) != 1 || !spans[1].Links()[0].SpanContext.Equal(spans[0].SpanContext()) {
		t.Fatal("worker should link to the scanner, not inherit its trace")
	}
}
