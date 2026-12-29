package model

import (
	"time"

	"github.com/google/uuid"
)

// CreateTripCommand is the validated application input, not a Kafka wire type.
type CreateTripCommand struct {
	CommandID uuid.UUID
	Data      TripData
	IssuedAt  time.Time
}

// TripCompletedEvent is independent of its broker transport and serialization.
type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}
