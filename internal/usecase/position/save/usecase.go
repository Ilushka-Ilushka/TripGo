// Package save adds a route point to an active trip.
package save

import (
	"context"
	"fmt"
	"time"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Usecase struct {
	repo    repository
	tx      txManager
	metrics metrics
	queue   checks
	now     func() time.Time
}

func New(repo repository, tx txManager, meter metrics, queue checks, now func() time.Time) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: meter, queue: queue, now: now}
}

func (u *Usecase) Execute(ctx context.Context, p model.Position) (model.Position, error) {
	if err := p.Validate(u.now()); err != nil {
		return model.Position{}, err
	}
	p.RecordedAt = p.RecordedAt.UTC().Truncate(time.Microsecond)
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		// Finish takes the same row lock, so it cannot complete between check and insert.
		t, err := u.repo.Get(ctx, p.TripID, true)
		if err != nil {
			return fmt.Errorf("lock trip: %w", err)
		}
		if t.Status != trip.StatusActive {
			return trip.ErrTripCompleted
		}
		p.ID, err = u.repo.InsertPosition(ctx, p)
		if err != nil {
			return fmt.Errorf("persist point: %w", err)
		}
		if err = u.repo.UpdateLastPosition(ctx, p.TripID, p.RecordedAt); err != nil {
			return fmt.Errorf("update freshness: %w", err)
		}
		return nil
	})
	if err != nil {
		return model.Position{}, fmt.Errorf("save position transaction: %w", err)
	}
	u.queue.Cancel(ctx, p.TripID)
	u.metrics.PositionSaved(ctx)
	return p, nil
}
