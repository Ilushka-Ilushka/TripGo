package create_test

import (
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/trip/create"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

const validBody = `{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c","driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5","start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},"price":0}`

func TestCreateHandler(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"success", nil, 201, ""}, {"busy", trip.ErrDriverBusy, 409, "driver_busy"}, {"internal", errors.New("SQL private error"), 500, "internal_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			uc := NewMockusecase(ctrl)
			id := uuid.New()
			uc.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(model.Trip{ID: id, Status: trip.StatusActive}, tc.err)
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", "/api/v1/trips", strings.NewReader(validBody))
			create.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))).Handle(w, r, api.CreateTripParams{})
			if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.code) || strings.Contains(w.Body.String(), "SQL private") {
				t.Fatalf("response %d %s", w.Code, w.Body)
			}
			if tc.err == nil && (w.Header().Get("Location") != "/api/v1/trips/"+id.String() || !strings.Contains(w.Body.String(), id.String())) {
				t.Fatalf("created response %s", w.Body)
			}
		})
	}
}

func TestInvalidBodyNeverCallsUsecase(t *testing.T) {
	for _, body := range []string{"{", "{}", "null", validBody + "{}", strings.Replace(validBody, `"price":0`, `"price":-1`, 1)} {
		ctrl := gomock.NewController(t)
		uc := NewMockusecase(ctrl)
		w := httptest.NewRecorder()
		create.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))).Handle(w, httptest.NewRequest("POST", "/api/v1/trips", strings.NewReader(body)), api.CreateTripParams{})
		if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_request") {
			t.Fatalf("response %d %s", w.Code, w.Body)
		}
	}
}
