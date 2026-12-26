// Package push requests fresh positions over one long-lived gRPC channel.
package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Ilushka-Ilushka/TripGo/internal/generated/push/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Client struct {
	conn     *grpc.ClientConn
	service  pushv1.PushServiceClient
	timeout  time.Duration
	log      *slog.Logger
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration, tp trace.TracerProvider, mp metric.MeterProvider, log *slog.Logger) (*Client, error) {
	host, port, err := net.SplitHostPort(addr)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, "/@?# \t\n") || portErr != nil || n == 0 {
		return nil, errors.New("invalid push gRPC address")
	}
	if timeout <= 0 {
		return nil, errors.New("push request timeout must be positive")
	}
	duration, err := mp.Meter("tripgo/push").Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("push duration: %w", err)
	}
	// otelgrpc reports milliseconds. Keep its spans and W3C propagation, but
	// record only the course histogram in seconds, once per logical request.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler(
		otelgrpc.WithTracerProvider(tp), otelgrpc.WithPropagators(propagation.TraceContext{}), otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
	)))
	if err != nil {
		return nil, fmt.Errorf("open push channel: %w", err)
	}
	return &Client{conn: conn, service: pushv1.NewPushServiceClient(conn), timeout: timeout, log: log, duration: duration}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) RequestPosition(ctx context.Context, trip model.StaleTrip) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	start := time.Now()
	_, err := c.service.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId: uuid.NewString(), RecipientId: trip.DriverID.String(), Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": trip.TripID.String()},
	})
	code := status.Code(err)
	c.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("rpc.method", "SendPush"), attribute.Int("rpc.grpc.status_code", int(code))))
	if err != nil {
		c.log.WarnContext(ctx, "push request failed", "rpc.grpc.status_code", code.String(), "trip_id", trip.TripID.String())
		return status.Error(code, "push request failed")
	}
	return nil
}
