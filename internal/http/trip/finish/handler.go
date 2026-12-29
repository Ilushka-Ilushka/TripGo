// Package finish implements the finish trip HTTP action.
package finish

import (
	"io"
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
	body, err := io.ReadAll(r.Body)
	if err != nil || len(body) != 0 {
		domainerror.Invalid(w, r)
		return
	}
	t, err := h.usecase.Execute(r.Context(), id)
	if err != nil {
		if status, _ := domainerror.Problem(err); status >= 500 {
			h.log.ErrorContext(r.Context(), "finish trip failed", "error", err)
		}
		domainerror.Write(w, r, err)
		return
	}
	trip.WriteJSON(w, http.StatusOK, trip.Response(t))
}
