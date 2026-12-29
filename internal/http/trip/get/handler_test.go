package get_test

import (
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/trip/get"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestGetHandler(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{{nil, 200, ""}, {trip.ErrTripNotFound, 404, "trip_not_found"}, {errors.New("SQL secret"), 500, "internal_error"}} {
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		id := uuid.New()
		uc.EXPECT().Execute(gomock.Any(), id).Return(model.Trip{ID: id}, tc.err)
		w := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "/api/v1/trips/"+id.String(), nil)
		get.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))).Handle(w, r, id)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) || strings.Contains(w.Body.String(), "SQL secret") {
			t.Fatalf("response %d %s", w.Code, w.Body)
		}
	}
}
