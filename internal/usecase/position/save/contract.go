//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package save

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type repository interface {
	Get(context.Context, uuid.UUID, bool) (model.Trip, error)
	InsertPosition(context.Context, model.Position) (int64, error)
	UpdateLastPosition(context.Context, uuid.UUID, time.Time) error
}
type (
	txManager interface {
		Do(context.Context, func(context.Context) error) error
	}
	checks interface {
		Cancel(context.Context, uuid.UUID)
	}
	metrics interface{ PositionSaved(context.Context) }
)
