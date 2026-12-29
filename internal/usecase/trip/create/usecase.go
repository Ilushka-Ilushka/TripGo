// Package create implements atomic trip creation.
package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics metrics
	log     *slog.Logger
}

func New(repo tripRepository, tx txManager, meter metrics, log *slog.Logger) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: meter, log: log}
}

func (u *Usecase) Execute(ctx context.Context, data model.TripData) (model.Trip, error) {
	t, err := trip.New(data, uuid.New(), time.Now())
	if err != nil {
		return model.Trip{}, fmt.Errorf("validate trip: %w", err)
	}
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		if err := u.repo.Create(ctx, t); err != nil {
			return fmt.Errorf("insert trip: %w", err)
		}
		if err := u.repo.History(ctx, t.ID, nil, t.Status, t.StartedAt); err != nil {
			return fmt.Errorf("insert initial trip history: %w", err)
		}
		u.tx.AfterCommit(ctx, func(ctx context.Context) {
			u.metrics.TripCreated(ctx)
			u.log.InfoContext(ctx, "trip created", "trip_id", t.ID.String())
		})
		return nil
	})
	if err != nil {
		return model.Trip{}, fmt.Errorf("create trip transaction: %w", err)
	}
	return t, nil
}
