package trip

import (
	"time"

	"github.com/google/uuid"
)

type Position struct {
	ID          int64
	TripID      uuid.UUID
	Coordinates Coordinates
	RecordedAt  time.Time
}

func (p Position) Validate(now time.Time) error {
	if p.RecordedAt.IsZero() || p.RecordedAt.After(now.Add(time.Minute)) {
		return &ValidationError{Field: "recorded_at", Reason: "required and at most one minute ahead"}
	}
	return p.Coordinates.validate("coordinates")
}
