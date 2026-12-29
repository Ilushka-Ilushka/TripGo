package listpositions

import (
	"context"

	domain "github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip"
)

func Handle(ctx context.Context, uc trip.Lister, r *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	id, err := trip.ParseID(r.GetTripId())
	if err != nil {
		return nil, err
	}
	from, to, limit := r.GetFrom(), r.GetTo(), int(r.GetLimit())
	if limit < 0 || (from != nil && from.CheckValid() != nil) || (to != nil && to.CheckValid() != nil) || (from != nil && to != nil && from.AsTime().After(to.AsTime())) {
		return nil, &domain.ValidationError{Field: "filter", Reason: "invalid bounds"}
	}
	points, err := uc.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	// Preserve repository order. Both time bounds are inclusive; zero limit means all.
	out := &pb.ListPositionsResponse{}
	for _, p := range points {
		if (from != nil && p.RecordedAt.Before(from.AsTime())) || (to != nil && p.RecordedAt.After(to.AsTime())) {
			continue
		}
		out.Positions = append(out.Positions, trip.Position(p))
		if len(out.Positions) == limit {
			break
		}
	}
	return out, nil
}
