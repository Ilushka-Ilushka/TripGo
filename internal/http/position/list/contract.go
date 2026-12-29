//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package list

import (
	"context"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type usecase interface {
	Execute(context.Context, uuid.UUID) ([]model.Position, error)
}
