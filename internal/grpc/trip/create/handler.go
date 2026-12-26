package create

import (
	"context"

	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func Handle(ctx context.Context, uc trip.Creator, r *pb.CreateTripRequest) (*pb.Trip, error) {
	user, err := trip.ParseID(r.GetUserId())
	if err != nil {
		return nil, err
	}
	driver, err := trip.ParseID(r.GetDriverId())
	if err != nil {
		return nil, err
	}
	start, err := trip.Coordinates(r.GetStartPoint())
	if err != nil {
		return nil, err
	}
	end, err := trip.Coordinates(r.GetEndPoint())
	if err != nil {
		return nil, err
	}
	return trip.Response(uc.Execute(ctx, model.TripData{UserID: user, DriverID: driver, Start: start, End: end, Price: r.GetPrice()}))
}
