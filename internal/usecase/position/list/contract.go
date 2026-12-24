//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package list

import (
	"context"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type repository interface {
	Get(context.Context, uuid.UUID, bool) (model.Trip, error)
	ListPositions(context.Context, uuid.UUID) ([]model.Position, error)
}
