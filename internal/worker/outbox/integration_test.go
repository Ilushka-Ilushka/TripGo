//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	storage "github.com/Ilushka-Ilushka/TripGo/internal/repository/outbox"
	trips "github.com/Ilushka-Ilushka/TripGo/internal/repository/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/finish"
	"github.com/Ilushka-Ilushka/TripGo/internal/worker/outbox"
)

// Poll consumes all eligible rows, so each test needs a private search_path,
// shared by its replicas but invisible to live workers and parallel tests.
func isolatedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{"outbox_" + uuid.NewString()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err = pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	_, err = pool.Exec(ctx, `CREATE TABLE trips (LIKE public.trips INCLUDING ALL);
        CREATE TABLE trip_status_history (LIKE public.trip_status_history INCLUDING ALL EXCLUDING DEFAULTS);
        ALTER TABLE trip_status_history ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY;
        CREATE TABLE outbox_events (LIKE public.outbox_events INCLUDING ALL)`)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

type notifications struct{ completed, cancelled int }

func (n *notifications) TripCompleted(context.Context)     { n.completed++ }
func (n *notifications) Cancel(context.Context, uuid.UUID) { n.cancelled++ }

func TestFinishAndOutboxAtomicity(t *testing.T) {
	pool := isolatedPool(t)
	ctx := t.Context()
	store := storage.New(pool, time.Second)
	repo := trips.New(pool, time.Second)
	tx := transaction.New(pool, 5*time.Second)
	notes := &notifications{}
	uc := finish.New(repo, tx, notes, notes, store, logger())
	v, err := trip.New(trip.Data{DriverID: uuid.New(), UserID: uuid.New(), Price: 1300}, uuid.New(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Create(ctx, v); err != nil {
		t.Fatal(err)
	}
	check := func(want string, count int) {
		t.Helper()
		got, err := repo.Get(ctx, v.ID, false)
		if err != nil || got.Status != want {
			t.Fatalf("status %s, err %v", got.Status, err)
		}
		var history, events int
		if err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM trip_status_history),
            (SELECT count(*) FROM outbox_events WHERE id=(payload->>'event_id')::uuid
             AND aggregate_id=$1 AND published_at IS NULL AND event_type='trip.completed')`, v.ID).Scan(&history, &events); err != nil {
			t.Fatal(err)
		}
		if history != count || events != count || notes.completed != count || notes.cancelled != count {
			t.Fatalf("history=%d events=%d notices=%+v", history, events, notes)
		}
	}
	if _, err = pool.Exec(ctx, "ALTER TABLE outbox_events ADD CONSTRAINT force_failure CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	if _, err = uc.Execute(ctx, v.ID); err == nil {
		t.Fatal("failed outbox insert should abort finish")
	}
	check(trip.StatusActive, 0)
	if _, err = pool.Exec(ctx, "ALTER TABLE outbox_events DROP CONSTRAINT force_failure"); err != nil {
		t.Fatal(err)
	}
	abort := errors.New("abort outer transaction")
	err = tx.Do(ctx, func(ctx context.Context) error {
		if _, err := uc.Execute(ctx, v.ID); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	check(trip.StatusActive, 0)
	if _, err = uc.Execute(ctx, v.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = uc.Execute(ctx, v.ID); !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("duplicate finish: %v", err)
	}
	check(trip.StatusCompleted, 1)
}

func eventFor(id uuid.UUID) model.TripCompletedEvent {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return model.TripCompletedEvent{EventID: uuid.New(), TripID: id, EventType: "trip.completed", UserID: uuid.New(), DriverID: uuid.New(), StartedAt: now.Add(-time.Hour), FinishedAt: now, OccurredAt: now}
}

func seed(t *testing.T, ctx context.Context, pool *pgxpool.Pool, events ...model.TripCompletedEvent) {
	t.Helper()
	store := storage.New(pool, time.Second)
	err := transaction.New(pool, 5*time.Second).Do(ctx, func(ctx context.Context) error {
		for _, e := range events {
			if err := store.Enqueue(ctx, e); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func replica(pool *pgxpool.Pool, pub *Mockpublisher, retry *Mockbackoff, meter *Mockmetrics, batch int) *outbox.Worker {
	cfg := outbox.Config{BatchSize: batch, PublishTimeout: 5 * time.Second, QueryTimeout: time.Second, PollInterval: time.Second}
	return outbox.New(cfg, storage.New(pool, time.Second), transaction.New(pool, 8*time.Second), pub, retry, meter, logger())
}

func TestRestartRetriesSameEventBeforeSuccessor(t *testing.T) {
	pool := isolatedPool(t)
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	pub, retry, meter := NewMockpublisher(ctrl), NewMockbackoff(ctrl), NewMockmetrics(ctrl)
	first := eventFor(uuid.New())
	next := eventFor(first.TripID)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled})
	seed(t, trace.ContextWithSpanContext(ctx, sc), pool, first, next)
	meter.EXPECT().OutboxAge(gomock.Any(), gomock.Any()).Times(4)
	meter.EXPECT().OutboxPublished(gomock.Any(), "error")
	pub.EXPECT().PublishCompleted(gomock.Any(), first).Return(context.DeadlineExceeded)
	retry.EXPECT().Delay(0).Return(time.Hour)
	if err := replica(pool, pub, retry, meter, 10).Poll(ctx); err != nil {
		t.Fatal(err)
	}
	var pending bool
	if err := pool.QueryRow(ctx, `SELECT published_at IS NULL AND attempts=1 AND last_error IS NOT NULL
        AND next_attempt_at>now() FROM outbox_events WHERE id=$1`, first.EventID).Scan(&pending); err != nil || !pending {
		t.Fatalf("not postponed: %v, %v", pending, err)
	}
	restarted := replica(pool, pub, retry, meter, 10)
	if err := restarted.Poll(ctx); err != nil {
		t.Fatal(err)
	} // no publish, including successor
	if _, err := pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now() WHERE id=$1", first.EventID); err != nil {
		t.Fatal(err)
	}
	for _, want := range []model.TripCompletedEvent{first, next} {
		pub.EXPECT().PublishCompleted(gomock.Any(), want).DoAndReturn(func(ctx context.Context, _ model.TripCompletedEvent) error {
			if trace.SpanContextFromContext(ctx).TraceID() != sc.TraceID() {
				t.Error("lost persisted trace")
			}
			return nil
		})
		meter.EXPECT().OutboxPublished(gomock.Any(), "ok")
		if err := restarted.Poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := storage.New(pool, time.Second).CountPending(ctx); err != nil || n != 0 {
		t.Fatalf("pending=%d err=%v", n, err)
	}
}

func TestConcurrentPublishersSkipLockedHeadNotItsSuccessor(t *testing.T) {
	pool := isolatedPool(t)
	ctrl := gomock.NewController(t)
	pub, retry, meter := NewMockpublisher(ctrl), NewMockbackoff(ctrl), NewMockmetrics(ctrl)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	first := eventFor(uuid.New())
	next, other := eventFor(first.TripID), eventFor(uuid.New())
	seed(t, ctx, pool, first, next, other)
	entered, release := make(chan struct{}), make(chan struct{})
	meter.EXPECT().OutboxAge(gomock.Any(), gomock.Any()).Times(3)
	meter.EXPECT().OutboxPublished(gomock.Any(), "ok").Times(3)
	pub.EXPECT().PublishCompleted(gomock.Any(), first).DoAndReturn(func(ctx context.Context, _ model.TripCompletedEvent) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	a, b := replica(pool, pub, retry, meter, 1), replica(pool, pub, retry, meter, 10)
	done := make(chan error, 1)
	go func() { done <- a.Poll(ctx) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("first replica returned early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pub.EXPECT().PublishCompleted(gomock.Any(), other).Return(nil)
	err := b.Poll(ctx)
	close(release)
	if aErr := <-done; aErr != nil || err != nil {
		t.Fatalf("replica A: %v, B: %v", aErr, err)
	}
	pub.EXPECT().PublishCompleted(gomock.Any(), next).Return(nil)
	if err = b.Poll(ctx); err != nil {
		t.Fatal(err)
	}
}
