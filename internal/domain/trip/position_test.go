package trip_test

import (
	"testing"
	"time"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
)

func TestPositionClockSkew(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		at    time.Time
		valid bool
	}{{time.Time{}, false}, {now.Add(time.Minute), true}, {now.Add(time.Minute + time.Nanosecond), false}, {now.Add(-24 * time.Hour), true}} {
		p := trip.Position{RecordedAt: tc.at, Coordinates: trip.Coordinates{Latitude: 90, Longitude: -180}}
		if err := p.Validate(now); (err == nil) != tc.valid {
			t.Errorf("recorded at %v: %v", tc.at, err)
		}
	}
}
