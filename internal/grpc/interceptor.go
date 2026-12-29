package grpc

import (
	"context"
	"errors"
	"log/slog"
	"path"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
)

func rpcError(err error) error {
	var validation *trip.ValidationError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver busy")
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

type observer struct {
	log      *slog.Logger
	duration metric.Float64Histogram
}

func (o observer) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (resp any, err error) {
	defer o.finish(ctx, info.FullMethod, time.Now(), &err)
	resp, err = next(ctx, req)
	// The health service already returns native gRPC statuses.
	if _, ok := info.Server.(*service); ok {
		err = rpcError(err)
	}
	return resp, err
}

func (o observer) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) (err error) {
	defer o.finish(stream.Context(), info.FullMethod, time.Now(), &err)
	return next(srv, stream)
}

func (o observer) finish(ctx context.Context, method string, start time.Time, err *error) {
	if recover() != nil {
		o.log.ErrorContext(ctx, "recovered gRPC panic", "rpc.method", method, "stack", string(debug.Stack()))
		*err = status.Error(codes.Internal, "internal error")
	}
	elapsed := time.Since(start)
	code := status.Code(*err)
	o.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attribute.String("rpc.method", path.Base(method)), attribute.Int("rpc.grpc.status_code", int(code))))
	level := slog.LevelInfo
	if code == codes.Internal {
		level = slog.LevelError
	}
	o.log.Log(ctx, level, "gRPC request", "rpc.method", method, "rpc.grpc.status_code", code.String(), "duration", elapsed)
}
