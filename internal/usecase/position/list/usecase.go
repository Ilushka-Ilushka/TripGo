// Package list reads routes for active and completed trips.
package list

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Usecase struct{ repo repository }

func New(repo repository) *Usecase { return &Usecase{repo: repo} }

func (u *Usecase) Execute(ctx context.Context, id uuid.UUID) ([]model.Position, error) {
	if _, err := u.repo.Get(ctx, id, false); err != nil {
		return nil, fmt.Errorf("find trip: %w", err)
	}
	points, err := u.repo.ListPositions(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	return points, nil
}
