//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package create

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type tripRepository interface {
	Create(context.Context, model.Trip) error
	History(context.Context, uuid.UUID, *string, string, time.Time) error
}

type txManager interface {
	Do(context.Context, func(context.Context) error) error
	AfterCommit(context.Context, func(context.Context))
}
type metrics interface{ TripCreated(context.Context) }
