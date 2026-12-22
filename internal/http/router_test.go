package http

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	createhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/create"
	finishhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/finish"
)

func invalidActions() Actions {
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	return Actions{Create: createhandler.New(nil, log).Handle, Finish: finishhandler.New(nil, log).Handle}
}

func TestHealthAndReadiness(t *testing.T) {
	for _, tc := range []struct {
		path   string
		dbErr  error
		status int
		body   string
	}{{"/health", errors.New("offline"), 200, "ok"}, {"/ready", nil, 200, "ok"}, {"/ready", errors.New("offline"), 503, "unavailable"}} {
		t.Run(tc.path+tc.body, func(t *testing.T) {
			calls := 0
			h, err := New(Actions{}, func(context.Context) error { calls++; return tc.dbErr }, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
			if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.body) {
				t.Fatalf("response %d %s", w.Code, w.Body)
			}
			if tc.path == "/health" && calls != 0 {
				t.Fatal("health accessed database")
			}
		})
	}
}

func TestInvalidRequestsNeverReachBusinessLogic(t *testing.T) {
	base := `{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c","driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5","start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},"price":0}`
	for _, body := range []string{`{}`, `null`, base + `{}`, strings.Replace(base, `"price":0`, `"price":-1`, 1), strings.Replace(base, `"price":0`, `"price":0,"extra":true`, 1), strings.Replace(base, `"latitude":0`, `"latitude":91`, 1), strings.Replace(base, `"latitude":0`, `"latitude":null`, 1), strings.Replace(base, `"longitude":0`, `"extra":0`, 1), strings.Replace(base, `"price":0`, `"price":null`, 1), strings.Replace(base, `"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c"`, `"user_id":"00000000-0000-0000-0000-000000000000"`, 1)} {
		t.Run(body, func(t *testing.T) {
			h, err := New(invalidActions(), nil, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest("POST", "/api/v1/trips", strings.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != 400 || w.Header().Get("Content-Type") != "application/problem+json" || !strings.Contains(w.Body.String(), "invalid_request") {
				t.Fatalf("response %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestInvalidTripID(t *testing.T) {
	h, err := New(Actions{}, nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/trips/not-a-uuid", nil))
	if w.Code != 400 {
		t.Fatalf("response %d", w.Code)
	}
}

func TestFinishRejectsBodyBeforeBusinessLogic(t *testing.T) {
	for _, body := range []string{`{}`, `garbage`, ` `} {
		t.Run(body, func(t *testing.T) {
			h, err := New(invalidActions(), nil, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", "/api/v1/trips/5cb72c04-7650-45c9-a79b-bcdba0631e0c/finish", strings.NewReader(body))
			h.ServeHTTP(w, r)
			if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_request") {
				t.Fatalf("response %d %s", w.Code, w.Body)
			}
		})
	}
}
