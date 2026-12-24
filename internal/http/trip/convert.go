// Package trip contains transport-only trip response conversion.
package trip

import (
	"encoding/json"
	"net/http"

	"github.com/Ilushka-Ilushka/TripGo/api"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func Response(t model.Trip) api.Trip {
	return api.Trip{
		Id: t.ID, UserId: t.UserID, DriverId: t.DriverID,
		LastPositionAt: t.LastPositionAt,
		StartPoint:     api.Coordinates{Latitude: t.Start.Latitude, Longitude: t.Start.Longitude},
		EndPoint:       api.Coordinates{Latitude: t.End.Latitude, Longitude: t.End.Longitude},
		Price:          t.Price, Status: api.TripStatus(t.Status), StartedAt: t.StartedAt, FinishedAt: t.FinishedAt,
	}
}

func Position(p model.Position) api.TripPosition {
	return api.TripPosition{Id: p.ID, TripId: p.TripID, RecordedAt: p.RecordedAt, Coordinates: api.Coordinates{Latitude: p.Coordinates.Latitude, Longitude: p.Coordinates.Longitude}}
}

func WriteJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		return
	}
}
