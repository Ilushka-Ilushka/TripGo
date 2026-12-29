// Package http assembles transport actions and contract validation.
package http

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers/legacy"
	"github.com/go-chi/chi/v5"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/contracts"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/domainerror"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/trip"
)

type Actions struct {
	Create        func(http.ResponseWriter, *http.Request, api.CreateTripParams)
	Get           func(http.ResponseWriter, *http.Request, api.TripId)
	Finish        func(http.ResponseWriter, *http.Request, api.TripId)
	SavePosition  func(http.ResponseWriter, *http.Request, api.TripId)
	ListPositions func(http.ResponseWriter, *http.Request, api.TripId)
}

type handler struct {
	actions Actions
	ping    func(context.Context) error
	timeout time.Duration
}

func New(actions Actions, ping func(context.Context) error, timeout time.Duration) (http.Handler, error) {
	h := &handler{actions: actions, ping: ping, timeout: timeout}
	spec, err := openapi3.NewLoader().LoadFromData(contracts.OpenAPI)
	if err != nil {
		return nil, fmt.Errorf("load OpenAPI: %w", err)
	}
	spec.Servers = nil
	validator, err := legacy.NewRouter(spec)
	if err != nil {
		return nil, fmt.Errorf("OpenAPI router: %w", err)
	}
	router := chi.NewRouter()
	router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			route, params, err := validator.FindRoute(r)
			if err == nil {
				err = openapi3filter.ValidateRequest(r.Context(), &openapi3filter.RequestValidationInput{Request: r, PathParams: params, Route: route})
			}
			if err != nil {
				domainerror.Invalid(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	return api.HandlerWithOptions(h, api.ChiServerOptions{BaseRouter: router, ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, _ error) { domainerror.Invalid(w, r) }}), nil
}

func (h *handler) CreateTrip(w http.ResponseWriter, r *http.Request, p api.CreateTripParams) {
	h.actions.Create(w, r, p)
}

func (h *handler) GetTrip(w http.ResponseWriter, r *http.Request, id api.TripId) {
	h.actions.Get(w, r, id)
}

func (h *handler) FinishTrip(w http.ResponseWriter, r *http.Request, id api.TripId) {
	h.actions.Finish(w, r, id)
}

func (h *handler) CreateTripPosition(w http.ResponseWriter, r *http.Request, id api.TripId) {
	h.actions.SavePosition(w, r, id)
}

func (h *handler) ListTripPositions(w http.ResponseWriter, r *http.Request, id api.TripId) {
	h.actions.ListPositions(w, r, id)
}

func (h *handler) Health(w http.ResponseWriter, _ *http.Request) {
	trip.WriteJSON(w, http.StatusOK, api.HealthResponse{Status: api.Ok})
}

func (h *handler) Ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	if h.ping(ctx) != nil {
		trip.WriteJSON(w, http.StatusServiceUnavailable, api.HealthResponse{Status: api.Unavailable})
		return
	}
	trip.WriteJSON(w, http.StatusOK, api.HealthResponse{Status: api.Ok})
}
