package get_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/get"
)

func TestGet(t *testing.T) {
	for _, want := range []error{nil, trip.ErrTripNotFound, errors.New("database failure")} {
		ctrl := gomock.NewController(t)
		repo := NewMocktripRepository(ctrl)
		id := uuid.New()
		repo.EXPECT().Get(gomock.Any(), id, false).Return(model.Trip{ID: id}, want)
		got, err := get.New(repo).Execute(context.Background(), id)
		if want != nil {
			if !errors.Is(err, want) {
				t.Fatalf("error %v", err)
			}
			continue
		}
		if err != nil || got.ID != id {
			t.Fatalf("result %#v %v", got, err)
		}
	}
}
