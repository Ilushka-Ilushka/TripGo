// Package trip defines the usecase boundaries and wire conversions shared by RPCs.
package trip

import (
	"context"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=contract.go -destination=../mocks_test.go -package=grpc_test

type (
	Creator interface {
		Execute(context.Context, model.TripData) (model.Trip, error)
	}
	ByID interface {
		Execute(context.Context, uuid.UUID) (model.Trip, error)
	}
	Saver interface {
		Execute(context.Context, model.Position) (model.Position, error)
	}
	Lister interface {
		Execute(context.Context, uuid.UUID) ([]model.Position, error)
	}
)
