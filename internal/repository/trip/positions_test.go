//go:build integration

package trip

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/save"
)

func createAt(t *testing.T, store *Store, started time.Time) model.Trip {
	t.Helper()
	v, err := trip.New(testData(), uuid.New(), started)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Create(t.Context(), v); err != nil {
		t.Fatal(err)
	}
	cleanTrip(t, store.pool, v.ID)
	return v
}

func TestStaleKeyset(t *testing.T) {
	store, _ := testStore(t)
	ctx := t.Context()
	// Restrict the fixture to a historical window, without truncating other data.
	started := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
	expected := make(map[uuid.UUID]uuid.UUID)
	for range 5 {
		v := createAt(t, store, started)
		expected[v.ID] = v.DriverID
	}
	fresh := createAt(t, store, started)
	if err := store.UpdateLastPosition(ctx, fresh.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	completed := createAt(t, store, started)
	if err := store.Complete(ctx, completed.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	createAt(t, store, time.Now())
	stale := createAt(t, store, time.Now())
	if err := store.UpdateLastPosition(ctx, stale.ID, started.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	expected[stale.ID] = stale.DriverID
	var cursor *model.StaleTrip
	for page := 0; page < 4; page++ {
		rows, err := store.ListStale(ctx, 100*365*24*time.Hour, cursor, 2)
		if err != nil {
			t.Fatal(err)
		}
		if page == 3 {
			if len(rows) != 0 || len(expected) != 0 {
				t.Fatalf("unexpected remainder: %v, missing %v", rows, expected)
			}
			return
		}
		if len(rows) != 2 || (page == 0 && rows[0].TripID != stale.ID) {
			t.Fatalf("page %d: %+v", page, rows)
		}
		for _, r := range rows {
			if expected[r.TripID] != r.DriverID {
				t.Fatalf("unexpected or repeated target %+v", r)
			}
			delete(expected, r.TripID)
		}
		cursor = &rows[len(rows)-1]
	}
}

// Fail after both SQL statements, while the usecase still owns the transaction.
type failingStore struct{ *Store }

func (s failingStore) UpdateLastPosition(ctx context.Context, id uuid.UUID, at time.Time) error {
	if err := s.Store.UpdateLastPosition(ctx, id, at); err != nil {
		return err
	}
	_, err := s.executor(ctx).Exec(ctx, "SELECT 1 / 0")
	return err
}

func TestPositionTransactionAndRoute(t *testing.T) {
	store, pool := testStore(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	v := createAt(t, store, now.Add(-time.Hour))
	tx := transaction.New(pool, 5*time.Second)
	uc := save.New(store, tx, noMetrics{}, noChecks{}, time.Now)
	p := model.Position{TripID: v.ID, Coordinates: model.Coordinates{Latitude: -90, Longitude: 180}, RecordedAt: now}
	first, err := uc.Execute(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	second, err := uc.Execute(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	p.RecordedAt = now.Add(-time.Minute)
	late, err := uc.Execute(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	p.RecordedAt = now.Add(time.Second)
	if _, err = save.New(failingStore{store}, tx, noMetrics{}, noChecks{}, time.Now).Execute(ctx, p); err == nil {
		t.Fatal("expected SQL error")
	}
	got, err := store.Get(ctx, v.ID, false)
	if err != nil || got.LastPositionAt == nil || *got.LastPositionAt != now {
		t.Fatalf("last timestamp %v: %v", got.LastPositionAt, err)
	}
	if err = store.Complete(ctx, v.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err = uc.Execute(ctx, p); !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("completed trip: %v", err)
	}
	route, err := store.ListPositions(ctx, v.ID)
	if err != nil || len(route) != 3 || route[0] != late || route[1] != first || route[2] != second {
		t.Fatalf("route %+v: %v", route, err)
	}
}
