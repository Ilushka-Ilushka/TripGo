package trip_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
)

func validData() trip.Data { return trip.Data{UserID: uuid.New(), DriverID: uuid.New(), Price: 100} }

func TestValidation(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		change      func(*trip.Data)
	}{
		{"user", "user_id", func(d *trip.Data) { d.UserID = uuid.Nil }},
		{"driver", "driver_id", func(d *trip.Data) { d.DriverID = uuid.Nil }},
		{"price", "price", func(d *trip.Data) { d.Price = -1 }},
		{"latitude", "start_point.latitude", func(d *trip.Data) { d.Start.Latitude = 91 }},
		{"longitude", "end_point.longitude", func(d *trip.Data) { d.End.Longitude = -181 }},
		{"nan", "end_point.latitude", func(d *trip.Data) { d.End.Latitude = math.NaN() }},
		{"infinity", "start_point.longitude", func(d *trip.Data) { d.Start.Longitude = math.Inf(1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := validData()
			tc.change(&data)
			_, err := trip.New(data, uuid.New(), time.Now())
			var invalid *trip.ValidationError
			if !errors.As(err, &invalid) || invalid.Field != tc.field || invalid.Error() == "" {
				t.Fatalf("validation = %v", err)
			}
		})
	}
	data := validData()
	data.Start = trip.Coordinates{Latitude: -90, Longitude: 180}
	data.End = trip.Coordinates{Latitude: 90, Longitude: -180}
	data.Price = 0
	if err := data.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestFinishAndTimestampPrecision(t *testing.T) {
	at := time.Date(2026, time.December, 29, 14, 1, 2, 123456789, time.FixedZone("local", 5*60*60))
	tt, err := trip.New(validData(), uuid.New(), at)
	if err != nil {
		t.Fatal(err)
	}
	if tt.Status != trip.StatusActive || tt.FinishedAt != nil || tt.StartedAt.Location() != time.UTC || tt.StartedAt.Nanosecond() != 123456000 {
		t.Fatalf("created = %#v", tt)
	}
	if err = tt.Finish(at.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if tt.Status != trip.StatusCompleted || tt.FinishedAt.Location() != time.UTC || tt.FinishedAt.Nanosecond() != 123456000 {
		t.Fatalf("finished = %#v", tt)
	}
	finished := *tt.FinishedAt
	if err = tt.Finish(at.Add(2 * time.Hour)); !errors.Is(err, trip.ErrTripCompleted) || !finished.Equal(*tt.FinishedAt) {
		t.Fatalf("repeat = %#v, %v", tt, err)
	}
}
