// Package list handles GET trip positions.
package list

import (
	"log/slog"
	"net/http"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/domainerror"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/trip"
)

type Handler struct {
	usecase usecase
	log     *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler { return &Handler{usecase: uc, log: log} }

func (h *Handler) Handle(w http.ResponseWriter, r *http.Request, id api.TripId) {
	points, err := h.usecase.Execute(r.Context(), id)
	if err != nil {
		if status, _ := domainerror.Problem(err); status >= 500 {
			h.log.ErrorContext(r.Context(), "list positions failed", "error", err)
		}
		domainerror.Write(w, r, err)
		return
	}
	resp := api.TripPositionsResponse{Positions: make([]api.TripPosition, len(points))}
	for i, p := range points {
		resp.Positions[i] = trip.Position(p)
	}
	trip.WriteJSON(w, http.StatusOK, resp)
}
