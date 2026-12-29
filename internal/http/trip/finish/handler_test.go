package finish_test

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
	"github.com/Ilushka-Ilushka/TripGo/internal/http/trip/finish"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestFinishHandler(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{{nil, 200, ""}, {trip.ErrTripCompleted, 409, "trip_completed"}, {trip.ErrTripNotFound, 404, "trip_not_found"}, {errors.New("SQL secret"), 500, "internal_error"}} {
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		id := uuid.New()
		uc.EXPECT().Execute(gomock.Any(), id).Return(model.Trip{ID: id, Status: trip.StatusCompleted}, tc.err)
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/api/v1/trips/"+id.String()+"/finish", nil)
		finish.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))).Handle(w, r, id)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) || strings.Contains(w.Body.String(), "SQL secret") {
			t.Fatalf("response %d %s", w.Code, w.Body)
		}
	}
}

func TestBodyRejected(t *testing.T) {
	ctrl := gomock.NewController(t)
	uc := NewMockusecase(ctrl)
	w := httptest.NewRecorder()
	finish.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))).Handle(w, httptest.NewRequest("POST", "/api/v1/trips/id/finish", strings.NewReader("{}")), uuid.New())
	if w.Code != 400 {
		t.Fatalf("response %d", w.Code)
	}
}
