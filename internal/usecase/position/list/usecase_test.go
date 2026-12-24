package list_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/list"
)

func TestList(t *testing.T) {
	for _, want := range []error{nil, trip.ErrTripNotFound, errors.New("read failed")} {
		repo := NewMockrepository(gomock.NewController(t))
		id := uuid.New()
		if errors.Is(want, trip.ErrTripNotFound) {
			repo.EXPECT().Get(gomock.Any(), id, false).Return(model.Trip{}, want)
		} else {
			repo.EXPECT().Get(gomock.Any(), id, false).Return(model.Trip{Status: trip.StatusCompleted}, nil)
			repo.EXPECT().ListPositions(gomock.Any(), id).Return([]model.Position{{ID: 1}}, want)
		}
		points, err := list.New(repo).Execute(t.Context(), id)
		if !errors.Is(err, want) || (err == nil && len(points) != 1) {
			t.Fatalf("got %v, %v", points, err)
		}
	}
}
