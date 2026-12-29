// Package grpc exposes TripService over the same usecases as HTTP.
package grpc

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip/addposition"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip/create"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip/finish"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip/get"
	"github.com/Ilushka-Ilushka/TripGo/internal/grpc/trip/listpositions"
)

type Actions struct {
	Create        trip.Creator
	Get, Finish   trip.ByID
	SavePosition  trip.Saver
	ListPositions trip.Lister
}

type service struct {
	pb.UnimplementedTripServiceServer
	actions Actions
}

func New(actions Actions, log *slog.Logger, tp trace.TracerProvider, mp metric.MeterProvider) *grpc.Server {
	// otelgrpc owns spans and W3C metadata; measure seconds rather than its default milliseconds.
	tracing := otelgrpc.NewServerHandler(otelgrpc.WithTracerProvider(tp), otelgrpc.WithPropagators(propagation.TraceContext{}), otelgrpc.WithMeterProvider(noop.NewMeterProvider()))
	duration, err := mp.Meter("tripgo/grpc").Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		log.Error("cannot create gRPC histogram", "error", err)
		duration = noop.Float64Histogram{}
	}
	obs := observer{log: log, duration: duration}
	server := grpc.NewServer(grpc.StatsHandler(tracing), grpc.UnaryInterceptor(obs.unary), grpc.StreamInterceptor(obs.stream))
	pb.RegisterTripServiceServer(server, &service{actions: actions})
	checks := health.NewServer()
	checks.SetServingStatus(pb.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, checks)
	reflection.Register(server)
	return server
}

func (s *service) CreateTrip(ctx context.Context, r *pb.CreateTripRequest) (*pb.Trip, error) {
	return create.Handle(ctx, s.actions.Create, r)
}

func (s *service) GetTrip(ctx context.Context, r *pb.GetTripRequest) (*pb.Trip, error) {
	return get.Handle(ctx, s.actions.Get, r)
}

func (s *service) FinishTrip(ctx context.Context, r *pb.FinishTripRequest) (*pb.Trip, error) {
	return finish.Handle(ctx, s.actions.Finish, r)
}

func (s *service) AddPosition(ctx context.Context, r *pb.AddPositionRequest) (*pb.Position, error) {
	return addposition.Handle(ctx, s.actions.SavePosition, r)
}

func (s *service) ListPositions(ctx context.Context, r *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	return listpositions.Handle(ctx, s.actions.ListPositions, r)
}
