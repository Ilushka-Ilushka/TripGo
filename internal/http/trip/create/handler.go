// Package create implements the create trip HTTP action.
package create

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

func (h *Handler) Handle(w http.ResponseWriter, r *http.Request, _ api.CreateTripParams) {
	var body api.CreateTripJSONRequestBody
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		domainerror.Invalid(w, r)
		return
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		domainerror.Invalid(w, r)
		return
	}
	data := model.TripData{
		UserID: body.UserId, DriverID: body.DriverId,
		Start: model.Coordinates{Latitude: body.StartPoint.Latitude, Longitude: body.StartPoint.Longitude},
		End:   model.Coordinates{Latitude: body.EndPoint.Latitude, Longitude: body.EndPoint.Longitude}, Price: body.Price,
	}
	if err := data.Validate(); err != nil {
		domainerror.Write(w, r, err)
		return
	}
	t, err := h.usecase.Execute(r.Context(), data)
	if err != nil {
		if status, _ := domainerror.Problem(err); status >= 500 {
			h.log.ErrorContext(r.Context(), "create trip failed", "error", err)
		}
		domainerror.Write(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/trips/"+t.ID.String())
	trip.WriteJSON(w, http.StatusCreated, trip.Response(t))
}
