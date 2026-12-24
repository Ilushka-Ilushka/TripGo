//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package save

import (
	"context"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type usecase interface {
	Execute(context.Context, model.Position) (model.Position, error)
}
