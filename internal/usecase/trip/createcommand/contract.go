//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package createcommand

import (
	"context"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type repository interface {
	LockCommand(context.Context, uuid.UUID) error
	CommandProcessed(context.Context, uuid.UUID) (bool, error)
	SaveCommand(context.Context, uuid.UUID, uuid.UUID) error
}

type (
	txManager interface {
		Do(context.Context, func(context.Context) error) error
	}
	creator interface {
		Execute(context.Context, model.TripData) (model.Trip, error)
	}
)
