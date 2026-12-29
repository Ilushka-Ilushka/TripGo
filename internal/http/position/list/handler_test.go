package list_test

import (
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	transport "github.com/Ilushka-Ilushka/TripGo/internal/http"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/position/list"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestListHTTP(t *testing.T) {
	id := uuid.New()
	for _, tc := range []struct {
		points []model.Position
		err    error
		status int
		part   string
	}{
		{nil, nil, 200, `"positions":[]`},
		{[]model.Position{{ID: 42, TripID: id}}, nil, 200, id.String()},
		{nil, trip.ErrTripNotFound, 404, "trip_not_found"},
		{nil, errors.New("private"), 500, "internal_error"},
	} {
		uc := NewMockusecase(gomock.NewController(t))
		uc.EXPECT().Execute(gomock.Any(), id).Return(tc.points, tc.err)
		action := list.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil)))
		h, err := transport.New(transport.Actions{ListPositions: action.Handle}, nil, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/trips/"+id.String()+"/positions", nil))
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.part) || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	}
}
