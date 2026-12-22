// Package domainerror translates domain errors to RFC 9457 responses once.
package domainerror

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
)

func Problem(err error) (int, api.Problem) {
	status, code, title := int32(http.StatusInternalServerError), "internal_error", "Internal Server Error"
	var validation *trip.ValidationError
	switch {
	case errors.Is(err, trip.ErrTripNotFound):
		status, code, title = http.StatusNotFound, "trip_not_found", "Trip not found"
	case errors.Is(err, trip.ErrTripCompleted):
		status, code, title = http.StatusConflict, "trip_completed", "Trip completed"
	case errors.Is(err, trip.ErrDriverBusy):
		status, code, title = http.StatusConflict, "driver_busy", "Driver busy"
	case errors.As(err, &validation):
		status, code, title = http.StatusBadRequest, "invalid_request", "Invalid request"
	}
	return int(status), api.Problem{Type: "https://tripgo.example/problems/" + strings.ReplaceAll(code, "_", "-"), Title: title, Status: status, Code: code, Detail: &title}
}

func Write(w http.ResponseWriter, r *http.Request, err error) {
	status, body := Problem(err)
	instance := r.URL.Path
	body.Instance = &instance
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	// An encoding/write error cannot be sent as a second HTTP response.
	if err := json.NewEncoder(w).Encode(body); err != nil {
		return
	}
}

func Invalid(w http.ResponseWriter, r *http.Request) {
	Write(w, r, &trip.ValidationError{Field: "request", Reason: "invalid request"})
}
