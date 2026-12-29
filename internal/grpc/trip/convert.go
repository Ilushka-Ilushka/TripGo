package trip

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func ParseID(value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &domain.ValidationError{Field: "id", Reason: "invalid UUID"}
	}
	return id, nil
}

func Coordinates(c *pb.Coordinates) (model.Coordinates, error) {
	if c == nil {
		return model.Coordinates{}, &domain.ValidationError{Field: "coordinates", Reason: "required"}
	}
	return model.Coordinates{Latitude: c.Latitude, Longitude: c.Longitude}, nil
}

func point(c model.Coordinates) *pb.Coordinates {
	return &pb.Coordinates{Latitude: c.Latitude, Longitude: c.Longitude}
}

func timestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil || t.IsZero() {
		return nil
	}
	return timestamppb.New(*t)
}

func Response(t model.Trip, err error) (*pb.Trip, error) {
	if err != nil {
		return nil, err
	}
	state := pb.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch t.Status {
	case domain.StatusActive:
		state = pb.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		state = pb.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &pb.Trip{
		Id: t.ID.String(), UserId: t.UserID.String(), DriverId: t.DriverID.String(),
		StartPoint: point(t.Start), EndPoint: point(t.End), Price: t.Price, Status: state,
		StartedAt: timestamp(&t.StartedAt), FinishedAt: timestamp(t.FinishedAt), LastPositionAt: timestamp(t.LastPositionAt),
	}, nil
}

func Position(p model.Position) *pb.Position {
	return &pb.Position{Id: p.ID, TripId: p.TripID.String(), Coordinates: point(p.Coordinates), RecordedAt: timestamp(&p.RecordedAt)}
}
