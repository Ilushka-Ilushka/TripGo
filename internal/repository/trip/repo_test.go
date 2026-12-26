//go:build integration

package trip

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	createcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/create"
	finishcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/finish"
)

// TEST_DATABASE_URL must point to a dedicated database with all migrations applied.
func testStore(t *testing.T) (*Store, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err = pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return New(pool, 5*time.Second), pool
}
func testData() trip.Data { return trip.Data{UserID: uuid.New(), DriverID: uuid.New(), Price: 1450} }
func cleanTrip(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) {
	t.Helper()
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DELETE FROM trips WHERE id=$1", id); err != nil {
			t.Error(err)
		}
	})
}

func TestConcurrentLifecycle(t *testing.T) {
	store, pool := testStore(t)
	tx := transaction.New(pool, 5*time.Second)
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	create := createcase.New(store, tx, noMetrics{}, log)
	finishcase := finishcase.New(store, tx, noMetrics{}, noChecks{}, noMetrics{}, log)
	ctx := context.Background()
	data := testData()
	var wg sync.WaitGroup
	results := make(chan error, 20)
	ids := make(chan uuid.UUID, 20)
	start := make(chan struct{})
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			v, err := create.Execute(ctx, data)
			if err == nil {
				ids <- v.ID
			}
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(ids)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, trip.ErrDriverBusy) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("create successes %d", success)
	}
	id := <-ids
	cleanTrip(t, pool, id)
	finish := make(chan error, 2)
	start = make(chan struct{})
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; _, err := finishcase.Execute(ctx, id); finish <- err }()
	}
	close(start)
	wg.Wait()
	close(finish)
	success = 0
	for err := range finish {
		if err == nil {
			success++
		} else if !errors.Is(err, trip.ErrTripCompleted) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("finish successes %d", success)
	}
	got, err := store.Get(ctx, id, false)
	if err != nil || got.Status != "completed" || got.FinishedAt == nil {
		t.Fatalf("get %#v %v", got, err)
	}
	var count int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1", id).Scan(&count); err != nil || count != 2 {
		t.Fatalf("history count %d: %v", count, err)
	}
}

func TestTransactionRollbackAndNesting(t *testing.T) {
	store, pool := testStore(t)
	tx := transaction.New(pool, 5*time.Second)
	ctx := context.Background()
	sentinel := errors.New("abort")
	for _, panics := range []bool{false, true} {
		id := uuid.New()
		cleanTrip(t, pool, id)
		func() {
			defer func() {
				v := recover()
				if panics && v != sentinel {
					t.Errorf("panic = %v", v)
				}
				if !panics && v != nil {
					t.Errorf("unexpected panic %v", v)
				}
			}()
			err := tx.Do(ctx, func(ctx context.Context) error {
				return tx.Do(ctx, func(nested context.Context) error {
					if store.executor(ctx) != store.executor(nested) {
						t.Fatal("nested transaction replaced executor")
					}
					v := trip.Trip{ID: id, Data: testData(), Status: "active", StartedAt: time.Now()}
					if err := store.Create(nested, v); err != nil {
						return err
					}
					if panics {
						panic(sentinel)
					}
					return sentinel
				})
			})
			if !panics && !errors.Is(err, sentinel) {
				t.Errorf("error = %v", err)
			}
		}()
		if _, err := store.Get(ctx, id, false); !errors.Is(err, trip.ErrTripNotFound) {
			t.Fatalf("rollback left trip: %v", err)
		}
	}
	id := uuid.New()
	cleanTrip(t, pool, id)
	err := tx.Do(ctx, func(ctx context.Context) error {
		if err := store.Create(ctx, trip.Trip{ID: id, Data: testData(), Status: "active", StartedAt: time.Now()}); err != nil {
			return err
		}
		return store.History(ctx, id, nil, "invalid-status", time.Now())
	})
	if err == nil {
		t.Fatal("expected second insert failure")
	}
	if _, err = store.Get(ctx, id, false); !errors.Is(err, trip.ErrTripNotFound) {
		t.Fatalf("failed history left trip: %v", err)
	}
}

type (
	noMetrics struct{}
	noChecks  struct{}
)

func (noChecks) Cancel(context.Context, uuid.UUID) {}
func (noMetrics) PositionSaved(context.Context)    {}

func (noMetrics) TripCreated(context.Context)                                      {}
func (noMetrics) TripCompleted(context.Context)                                    {}
func (noMetrics) PublishCompleted(context.Context, model.TripCompletedEvent) error { return nil }

func TestTimestampRoundTripMatchesCreateAndFinish(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	tx := transaction.New(pool, 5*time.Second)
	created, err := createcase.New(store, tx, noMetrics{}, log).Execute(ctx, testData())
	if err != nil {
		t.Fatal(err)
	}
	cleanTrip(t, pool, created.ID)
	assertEqual := func(want trip.Trip) {
		t.Helper()
		got, err := store.Get(ctx, want.ID, false)
		if err != nil {
			t.Fatal(err)
		}
		wantJSON, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		gotJSON, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		if string(wantJSON) != string(gotJSON) {
			t.Fatalf("timestamp representation changed after DB roundtrip:\n%s\n%s", wantJSON, gotJSON)
		}
		if got.StartedAt.Location() != time.UTC || got.StartedAt.Nanosecond()%1000 != 0 {
			t.Fatalf("noncanonical started_at %s", got.StartedAt)
		}
	}
	assertEqual(created)
	finished, err := finishcase.New(store, tx, noMetrics{}, noChecks{}, noMetrics{}, log).Execute(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(finished)
	if finished.FinishedAt.Location() != time.UTC || finished.FinishedAt.Nanosecond()%1000 != 0 {
		t.Fatalf("noncanonical finished_at %s", finished.FinishedAt)
	}
	count, err := store.CountActive(ctx)
	if err != nil || count < 0 {
		t.Fatalf("active trips %d: %v", count, err)
	}
}
