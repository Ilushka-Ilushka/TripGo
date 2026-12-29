package domainerror_test

import (
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/domainerror"
)

func TestProblem(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{trip.ErrTripNotFound, 404, "trip_not_found"}, {trip.ErrTripCompleted, 409, "trip_completed"}, {trip.ErrDriverBusy, 409, "driver_busy"}, {&trip.ValidationError{Field: "price", Reason: "negative"}, 400, "invalid_request"}, {errors.New("SQL password secret"), 500, "internal_error"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			err := fmt.Errorf("context: %w", tc.err)
			status, body := domainerror.Problem(err)
			if status != tc.status || body.Code != tc.code || int(body.Status) != status {
				t.Fatalf("problem %d %#v", status, body)
			}
			w := httptest.NewRecorder()
			domainerror.Write(w, httptest.NewRequest("GET", "/api/v1/trips/missing", nil), err)
			if w.Code != status || w.Header().Get("Content-Type") != "application/problem+json" || strings.Contains(w.Body.String(), "SQL") || strings.Contains(w.Body.String(), "password") {
				t.Fatalf("response %d %s", w.Code, w.Body)
			}
		})
	}
}
