//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=$GOPACKAGE

package positions

import (
	"context"
	"time"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type repository interface {
	ListStale(context.Context, time.Duration, *model.StaleTrip, int) ([]model.StaleTrip, error)
}

type gateway interface {
	RequestPosition(context.Context, model.StaleTrip) error
}

type metrics interface {
	StaleCheck(context.Context, string)
	RowsRead(context.Context, int)
	PositionRequest(context.Context, string, time.Duration)
}

type ticker interface {
	Ticks() <-chan time.Time
	Stop()
}
