// Package httpapi implements the generated lab 01 HTTP interface.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/contracts"
	"github.com/Ilushka-Ilushka/TripGo/internal/trip"
	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers/legacy"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type Handler struct {
	service *trip.Service
	ping    func(context.Context) error
	timeout time.Duration
	log     *slog.Logger
}

func New(service *trip.Service, ping func(context.Context) error, timeout time.Duration, log *slog.Logger) (http.Handler, error) {
	h := &Handler{service: service, ping: ping, timeout: timeout, log: log}
	spec, err := openapi3.NewLoader().LoadFromData(contracts.OpenAPI)
	if err != nil {
		return nil, fmt.Errorf("load OpenAPI: %w", err)
	}
	// Deployment hosts are configured independently of the illustrative server URL.
	spec.Servers = nil
	validator, err := legacy.NewRouter(spec)
	if err != nil {
		return nil, fmt.Errorf("OpenAPI router: %w", err)
	}
	router := chi.NewRouter()
	router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if recovered := recover(); recovered != nil {
					h.log.Error("request panic")
					h.problem(w, r, http.StatusInternalServerError, "internal_error", "Internal Server Error")
				}
			}()
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			route, params, err := validator.FindRoute(r)
			if err == nil {
				err = openapi3filter.ValidateRequest(r.Context(), &openapi3filter.RequestValidationInput{Request: r, PathParams: params, Route: route})
			}
			if err != nil {
				h.problem(w, r, 400, "invalid_request", "Invalid request")
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	return api.HandlerWithOptions(h, api.ChiServerOptions{BaseRouter: router, ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
		h.problem(w, r, 400, "invalid_request", "Invalid request")
	}}), nil
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func (h *Handler) problem(w http.ResponseWriter, r *http.Request, status int, code, title string) {
	detail := title
	instance := r.URL.Path
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(api.Problem{Type: "https://tripgo.example/problems/" + strings.ReplaceAll(code, "_", "-"), Title: title, Status: int32(status), Code: code, Detail: &detail, Instance: &instance})
}
func (h *Handler) failure(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, trip.ErrNotFound):
		h.problem(w, r, 404, "trip_not_found", "Trip not found")
	case errors.Is(err, trip.ErrCompleted):
		h.problem(w, r, 409, "trip_completed", "Trip completed")
	case errors.Is(err, trip.ErrDriverBusy):
		h.problem(w, r, 409, "driver_busy", "Driver busy")
	default:
		h.log.ErrorContext(r.Context(), "trip operation failed", "error", err)
		h.problem(w, r, 500, "internal_error", "Internal Server Error")
	}
}
func response(t trip.Trip) api.Trip {
	return api.Trip{
		Id: t.ID, UserId: t.UserID, DriverId: t.DriverID,
		StartPoint: api.Coordinates{Latitude: t.Start.Latitude, Longitude: t.Start.Longitude},
		EndPoint:   api.Coordinates{Latitude: t.End.Latitude, Longitude: t.End.Longitude},
		Price:      t.Price, Status: api.TripStatus(t.Status),
		StartedAt: t.StartedAt, FinishedAt: t.FinishedAt,
	}
}
func (h *Handler) CreateTrip(w http.ResponseWriter, r *http.Request, _ api.CreateTripParams) {
	var body api.CreateTripJSONRequestBody
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		h.problem(w, r, 400, "invalid_request", "Invalid request")
		return
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		h.problem(w, r, 400, "invalid_request", "Invalid request")
		return
	}
	if body.UserId == uuid.Nil || body.DriverId == uuid.Nil {
		h.problem(w, r, 400, "invalid_request", "Invalid request")
		return
	}
	data := trip.Data{
		UserID: body.UserId, DriverID: body.DriverId,
		Start: trip.Coordinates{Latitude: body.StartPoint.Latitude, Longitude: body.StartPoint.Longitude},
		End:   trip.Coordinates{Latitude: body.EndPoint.Latitude, Longitude: body.EndPoint.Longitude},
		Price: body.Price,
	}
	t, err := h.service.Create(r.Context(), data)
	if err != nil {
		h.failure(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/trips/"+t.ID.String())
	writeJSON(w, 201, response(t))
}
func (h *Handler) GetTrip(w http.ResponseWriter, r *http.Request, id api.TripId) {
	t, err := h.service.Get(r.Context(), id)
	if err != nil {
		h.failure(w, r, err)
		return
	}
	writeJSON(w, 200, response(t))
}
func (h *Handler) FinishTrip(w http.ResponseWriter, r *http.Request, id api.TripId) {
	body, err := io.ReadAll(r.Body)
	if err != nil || len(body) != 0 {
		h.problem(w, r, 400, "invalid_request", "Invalid request")
		return
	}
	t, err := h.service.Finish(r.Context(), id)
	if err != nil {
		h.failure(w, r, err)
		return
	}
	writeJSON(w, 200, response(t))
}
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, api.HealthResponse{Status: api.Ok})
}
func (h *Handler) Ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	if h.ping(ctx) != nil {
		writeJSON(w, 503, api.HealthResponse{Status: api.Unavailable})
		return
	}
	writeJSON(w, 200, api.HealthResponse{Status: api.Ok})
}
