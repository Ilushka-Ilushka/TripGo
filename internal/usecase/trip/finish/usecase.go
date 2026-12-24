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
	repo    tripRepository
	tx      txManager
	metrics metrics
	checks  checks
	log     *slog.Logger
}

func New(repo tripRepository, tx txManager, meter metrics, queue checks, log *slog.Logger) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: meter, checks: queue, log: log}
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
	return t, nil
}
