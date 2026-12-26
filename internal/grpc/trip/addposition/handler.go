package addposition

import (
	"context"

	domain "github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func Handle(ctx context.Context, uc trip.Saver, r *pb.AddPositionRequest) (*pb.Position, error) {
	id, err := trip.ParseID(r.GetTripId())
	if err != nil {
		return nil, err
	}
	coords, err := trip.Coordinates(r.GetCoordinates())
	if err != nil {
		return nil, err
	}
	if r.GetRecordedAt().CheckValid() != nil {
		return nil, &domain.ValidationError{Field: "recorded_at", Reason: "invalid timestamp"}
	}
	saved, err := uc.Execute(ctx, model.Position{TripID: id, Coordinates: coords, RecordedAt: r.GetRecordedAt().AsTime()})
	if err != nil {
		return nil, err
	}
	return trip.Position(saved), nil
}
