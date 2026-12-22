// Package get reads a trip through its persistence boundary.
package get

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Usecase struct{ repo tripRepository }

func New(repo tripRepository) *Usecase { return &Usecase{repo: repo} }

func (u *Usecase) Execute(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	t, err := u.repo.Get(ctx, id, false)
	if err != nil {
		return model.Trip{}, fmt.Errorf("get trip: %w", err)
	}
	return t, nil
}
