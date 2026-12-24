package model

import (
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
)

type Position = trip.Position

// StaleTrip carries the push target and the two-part scan cursor.
type StaleTrip struct {
	TripID, DriverID uuid.UUID
	LastSeenAt       time.Time
}
