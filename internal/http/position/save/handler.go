// Package save handles POST trip positions.
package save

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/domainerror"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Handler struct {
	usecase usecase
	log     *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler { return &Handler{usecase: uc, log: log} }

func (h *Handler) Handle(w http.ResponseWriter, r *http.Request, id api.TripId) {
	var body api.CreateTripPositionJSONRequestBody
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil || !errors.Is(dec.Decode(new(any)), io.EOF) {
		domainerror.Invalid(w, r)
		return
	}
	p, err := h.usecase.Execute(r.Context(), model.Position{TripID: id, RecordedAt: body.RecordedAt, Coordinates: model.Coordinates{Latitude: body.Coordinates.Latitude, Longitude: body.Coordinates.Longitude}})
	if err != nil {
		if status, _ := domainerror.Problem(err); status >= 500 {
			h.log.ErrorContext(r.Context(), "save position failed", "error", err)
		}
		domainerror.Write(w, r, err)
		return
	}
	trip.WriteJSON(w, http.StatusCreated, trip.Position(p))
}
