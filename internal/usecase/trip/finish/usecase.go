// Package finish completes an active trip and its history in one transaction.
package finish

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Usecase struct {
	repo      tripRepository
	tx        txManager
	metrics   metrics
	checks    checks
	publisher publisher
	log       *slog.Logger
}

func New(repo tripRepository, tx txManager, meter metrics, queue checks, events publisher, log *slog.Logger) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: meter, checks: queue, publisher: events, log: log}
}

func (u *Usecase) Execute(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	var t model.Trip
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		t, err = u.repo.Get(ctx, id, true)
		if err != nil {
			return fmt.Errorf("lock trip: %w", err)
		}
		previous := t.Status
		if err = t.Finish(time.Now()); err != nil {
			return fmt.Errorf("finish trip: %w", err)
		}
		if err = u.repo.Complete(ctx, id, *t.FinishedAt); err != nil {
			return fmt.Errorf("persist completion: %w", err)
		}
		if err = u.repo.History(ctx, id, &previous, t.Status, *t.FinishedAt); err != nil {
			return fmt.Errorf("insert completion history: %w", err)
		}
		return nil
	})
	if err != nil {
		return model.Trip{}, fmt.Errorf("finish trip transaction: %w", err)
	}
	u.checks.Cancel(ctx, id)
	u.metrics.TripCompleted(ctx)
	u.log.InfoContext(ctx, "trip completed", "trip_id", t.ID.String())
	event := model.TripCompletedEvent{
		EventID: uuid.New(), EventType: "trip.completed", TripID: t.ID, UserID: t.UserID, DriverID: t.DriverID, Price: t.Price,
		StartedAt: t.StartedAt, FinishedAt: *t.FinishedAt, OccurredAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	// The transport publisher owns Error logging and the publication metric.
	// The database is committed: a failed publication must not change success.
	_ = u.publisher.PublishCompleted(ctx, event)
	return t, nil
}
