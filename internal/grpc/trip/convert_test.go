package trip_test

import (
	"testing"
	"time"

	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestZeroValues(t *testing.T) {
	var zero time.Time
	r, err := trip.Response(model.Trip{LastPositionAt: &zero}, nil)
	if err != nil || r.Status != pb.TripStatus_TRIP_STATUS_UNSPECIFIED || r.StartedAt != nil || r.FinishedAt != nil || r.LastPositionAt != nil {
		t.Fatalf("zero values: %v, %v", r, err)
	}
	if trip.Position(model.Position{}).RecordedAt != nil {
		t.Error("zero recorded_at must be absent")
	}
	if _, err = trip.Coordinates(nil); err == nil {
		t.Error("accepted absent coordinates")
	}
	if _, err = trip.Coordinates(&pb.Coordinates{}); err != nil {
		t.Fatal(err)
	}
}
