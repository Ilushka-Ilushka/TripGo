//go:build integration

package trip

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	createcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/create"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/createcommand"
)

type createdMetric struct{ count atomic.Int64 }

func (m *createdMetric) TripCreated(context.Context) { m.count.Add(1) }

func TestConcurrentInboxReplay(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()
	meter := &createdMetric{}
	tx := transaction.New(pool, 5*time.Second)
	creator := createcase.New(store, tx, meter, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	inbox := createcommand.New(store, tx, creator)
	cmd := model.CreateTripCommand{CommandID: uuid.New(), IssuedAt: time.Now(), Data: testData()}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DELETE FROM trips WHERE driver_id=$1", cmd.Data.DriverID); err != nil {
			t.Error(err)
		}
	})
	var wg sync.WaitGroup
	results := make(chan bool, 12)
	errs := make(chan error, 12)
	start := make(chan struct{})
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			duplicate, err := inbox.Execute(ctx, cmd)
			results <- duplicate
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	duplicates := 0
	for duplicate := range results {
		if duplicate {
			duplicates++
		}
	}
	if duplicates != 11 || meter.count.Load() != 1 {
		t.Fatalf("duplicates=%d created metric=%d", duplicates, meter.count.Load())
	}
	var trips, histories, inboxRows int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", cmd.Data.DriverID).Scan(&trips); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history h JOIN trips t ON t.id=h.trip_id WHERE t.driver_id=$1", cmd.Data.DriverID).Scan(&histories); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1", cmd.CommandID).Scan(&inboxRows); err != nil {
		t.Fatal(err)
	}
	if trips != 1 || histories != 1 || inboxRows != 1 {
		t.Fatalf("trips=%d history=%d inbox=%d", trips, histories, inboxRows)
	}
}

type failingInbox struct{ *Store }

func (failingInbox) SaveCommand(context.Context, uuid.UUID, uuid.UUID) error {
	return errors.New("forced inbox failure")
}

func TestInboxFailureRollsBackTripAndNotifications(t *testing.T) {
	store, pool := testStore(t)
	ctx := context.Background()
	meter := &createdMetric{}
	tx := transaction.New(pool, 5*time.Second)
	creator := createcase.New(store, tx, meter, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	cmd := model.CreateTripCommand{CommandID: uuid.New(), IssuedAt: time.Now(), Data: testData()}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DELETE FROM trips WHERE driver_id=$1", cmd.Data.DriverID); err != nil {
			t.Error(err)
		}
	})
	if _, err := createcommand.New(failingInbox{store}, tx, creator).Execute(ctx, cmd); err == nil {
		t.Fatal("expected inbox failure")
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", cmd.Data.DriverID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	exists, err := store.CommandProcessed(ctx, cmd.CommandID)
	if err != nil || exists || count != 0 || meter.count.Load() != 0 {
		t.Fatalf("exists=%v trips=%d notifications=%d error=%v", exists, count, meter.count.Load(), err)
	}
	// An unrelated rollback cannot leak notifications into a subsequent commit.
	if _, err = createcommand.New(store, tx, creator).Execute(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if meter.count.Load() != 1 {
		t.Fatalf("notifications=%d", meter.count.Load())
	}
}
