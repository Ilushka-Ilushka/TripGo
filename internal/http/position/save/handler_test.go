package save_test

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
	"github.com/Ilushka-Ilushka/TripGo/internal/http/position/save"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestSaveHTTP(t *testing.T) {
	const body = `{"coordinates":{"latitude":0,"longitude":180},"recorded_at":"2026-01-01T00:00:00Z"}`
	id := uuid.New()
	point := model.Position{TripID: id, RecordedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Coordinates: model.Coordinates{Longitude: 180}}
	for _, tc := range []struct {
		body   string
		err    error
		status int
		part   string
	}{
		{body, nil, 201, `"id":42`},
		{body, trip.ErrTripCompleted, 409, "trip_completed"},
		{body, trip.ErrTripNotFound, 404, "trip_not_found"},
		{body, errors.New("private"), 500, "internal_error"},
		{body, &trip.ValidationError{Field: "recorded_at"}, 400, "invalid_request"},
		{body + `{}`, nil, 400, "invalid_request"},
		{strings.Replace(body, "180", "181", 1), nil, 400, "invalid_request"},
		{strings.Replace(body, `"latitude":0,`, "", 1), nil, 400, "invalid_request"},
		{strings.Replace(body, "2026-01-01", "bad", 1), nil, 400, "invalid_request"},
	} {
		uc := NewMockusecase(gomock.NewController(t))
		if tc.body == body {
			saved := point
			saved.ID = 42
			uc.EXPECT().Execute(gomock.Any(), point).Return(saved, tc.err)
		}
		action := save.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil)))
		h, err := transport.New(transport.Actions{SavePosition: action.Handle}, nil, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/api/v1/trips/"+id.String()+"/positions", strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(w, r)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.part) || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("%s: %d %s", tc.body, w.Code, w.Body)
		}
	}
}
