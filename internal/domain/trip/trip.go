// Package trip defines trip lifecycle rules without infrastructure dependencies.
package trip

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
)

const (
	StatusActive    = "active"
	StatusCompleted = "completed"
)

var (
	ErrTripNotFound  = errors.New("trip not found")
	ErrTripCompleted = errors.New("trip already completed")
	ErrDriverBusy    = errors.New("driver already has an active trip")
)

// ValidationError identifies an invalid model field, independently of transport.
type ValidationError struct{ Field, Reason string }

func (e *ValidationError) Error() string { return fmt.Sprintf("%s: %s", e.Field, e.Reason) }

type Coordinates struct{ Latitude, Longitude float64 }

type Data struct {
	UserID, DriverID uuid.UUID
	Start, End       Coordinates
	Price            int64
}

func (d Data) Validate() error {
	if d.UserID == uuid.Nil {
		return &ValidationError{Field: "user_id", Reason: "must not be empty"}
	}
	if d.DriverID == uuid.Nil {
		return &ValidationError{Field: "driver_id", Reason: "must not be empty"}
	}
	if d.Price < 0 {
		return &ValidationError{Field: "price", Reason: "must not be negative"}
	}
	for _, point := range []struct {
		name  string
		value Coordinates
	}{{"start_point", d.Start}, {"end_point", d.End}} {
		if math.IsNaN(point.value.Latitude) || math.IsInf(point.value.Latitude, 0) || point.value.Latitude < -90 || point.value.Latitude > 90 {
			return &ValidationError{Field: point.name + ".latitude", Reason: "must be between -90 and 90"}
		}
		if math.IsNaN(point.value.Longitude) || math.IsInf(point.value.Longitude, 0) || point.value.Longitude < -180 || point.value.Longitude > 180 {
			return &ValidationError{Field: point.name + ".longitude", Reason: "must be between -180 and 180"}
		}
	}
	return nil
}

type Trip struct {
	Data
	ID         uuid.UUID
	Status     string
	StartedAt  time.Time
	FinishedAt *time.Time
}

func New(data Data, id uuid.UUID, at time.Time) (Trip, error) {
	if err := data.Validate(); err != nil {
		return Trip{}, err
	}
	return Trip{Data: data, ID: id, Status: StatusActive, StartedAt: at.UTC().Truncate(time.Microsecond)}, nil
}

func (t *Trip) Finish(at time.Time) error {
	if t.Status != StatusActive {
		return ErrTripCompleted
	}
	now := at.UTC().Truncate(time.Microsecond)
	t.Status = StatusCompleted
	t.FinishedAt = &now
	return nil
}
