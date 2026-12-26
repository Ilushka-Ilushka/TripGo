package finish

import (
	"context"

	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip"
)

func Handle(ctx context.Context, uc trip.ByID, r *pb.FinishTripRequest) (*pb.Trip, error) {
	id, err := trip.ParseID(r.GetTripId())
	if err != nil {
		return nil, err
	}
	return trip.Response(uc.Execute(ctx, id))
}
