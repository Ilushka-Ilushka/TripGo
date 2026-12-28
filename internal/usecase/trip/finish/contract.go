//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package finish

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type tripRepository interface {
	Get(context.Context, uuid.UUID, bool) (model.Trip, error)
	Complete(context.Context, uuid.UUID, time.Time) error
	History(context.Context, uuid.UUID, *string, string, time.Time) error
}

type txManager interface {
	Do(context.Context, func(context.Context) error) error
	AfterCommit(context.Context, func(context.Context))
}
type (
	metrics interface{ TripCompleted(context.Context) }
	outbox  interface {
		Enqueue(context.Context, model.TripCompletedEvent) error
	}
	checks interface {
		Cancel(context.Context, uuid.UUID)
	}
)
