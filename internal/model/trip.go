// Package model names the domain values exchanged between application layers.
package model

import "github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"

// Aliases preserve a single domain representation without duplicate state rules.
type (
	Trip        = trip.Trip
	TripData    = trip.Data
	Coordinates = trip.Coordinates
)
