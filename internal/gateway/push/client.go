// Package push requests fresh positions over one long-lived gRPC channel.
package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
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
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Ilushka-Ilushka/TripGo/internal/generated/push/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/resilience"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Policy struct {
	Retry          *resilience.Retry
	Bucket         *resilience.Bucket
	AttemptTimeout time.Duration
}

type Client struct {
	policy   Policy
	conn     *grpc.ClientConn
	service  pushv1.PushServiceClient
	timeout  time.Duration
	log      *slog.Logger
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration, tp trace.TracerProvider, mp metric.MeterProvider, log *slog.Logger, policy Policy) (*Client, error) {
	host, port, err := net.SplitHostPort(addr)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, "/@?# \t\n") || portErr != nil || n == 0 {
		return nil, errors.New("invalid push gRPC address")
	}
	if timeout <= 0 {
		return nil, errors.New("push request timeout must be positive")
	}
	if policy.Retry == nil || policy.Bucket == nil || policy.AttemptTimeout <= 0 {
		return nil, errors.New("invalid push resilience policy")
	}
	duration, err := mp.Meter("tripgo/push").Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("push duration: %w", err)
	}
	// otelgrpc reports milliseconds. Keep its spans and W3C propagation, but
	// record the course histogram in seconds for each actual RPC.
	conn, err := grpc.NewClient(addr, grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler(
		otelgrpc.WithTracerProvider(tp), otelgrpc.WithPropagators(propagation.TraceContext{}), otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
	)))
	if err != nil {
		return nil, fmt.Errorf("open push channel: %w", err)
	}
	return &Client{conn: conn, service: pushv1.NewPushServiceClient(conn), timeout: timeout, log: log, duration: duration, policy: policy}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) RequestPosition(ctx context.Context, trip model.StaleTrip) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req := &pushv1.SendPushRequest{
		RequestId: uuid.NewString(), RecipientId: trip.DriverID.String(), Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": trip.TripID.String()},
	}
	var headers, trailers metadata.MD
	classify := func(err error) resilience.Decision { return classifyPush(err, headers, trailers) }
	err := c.policy.Retry.Do(ctx, "push", c.policy.AttemptTimeout, classify, func(attempt context.Context) error {
		if !c.policy.Bucket.Allow(attempt) {
			return errThrottled
		}
		headers, trailers = nil, nil
		start := time.Now()
		_, err := c.service.SendPush(attempt, req, grpc.Header(&headers), grpc.Trailer(&trailers))
		c.duration.Record(attempt, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("rpc.method", "SendPush"), attribute.Int("rpc.grpc.status_code", int(status.Code(err)))))
		return err
	})
	if errors.Is(err, errThrottled) {
		return status.Error(codes.ResourceExhausted, errThrottled.Error())
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Keep both the gRPC status and the worker's errors.Is cancellation check.
		return errors.Join(status.FromContextError(err).Err(), err)
	}
	code := status.Code(err)
	if err != nil {
		c.log.WarnContext(ctx, "push request failed", "rpc.grpc.status_code", code.String(), "trip_id", trip.TripID.String())
		return status.Error(code, "push request failed")
	}
	return nil
}

var errThrottled = errors.New("local push rate limit reached")

func classifyPush(err error, headers, trailers metadata.MD) resilience.Decision {
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Unavailable, codes.ResourceExhausted:
	default:
		return resilience.Decision{Retry: errors.Is(err, context.DeadlineExceeded)}
	}
	if values := trailers.Get("grpc-retry-pushback-ms"); len(values) > 0 {
		ms, parseErr := strconv.ParseInt(values[0], 10, 32)
		if parseErr != nil || ms < 0 || len(values) != 1 {
			return resilience.Decision{}
		}
		return resilience.Decision{Retry: true, HasRetryAfter: true, RetryAfter: time.Duration(ms) * time.Millisecond}
	}
	for _, detail := range status.Convert(err).Details() {
		if hint, ok := detail.(*errdetails.RetryInfo); ok && hint.RetryDelay.IsValid() && hint.RetryDelay.AsDuration() >= 0 {
			return resilience.Decision{Retry: true, HasRetryAfter: true, RetryAfter: hint.RetryDelay.AsDuration()}
		}
	}
	for _, md := range []metadata.MD{trailers, headers} {
		if values := md.Get("retry-after"); len(values) > 0 {
			return resilience.HTTPStatus(http.StatusTooManyRequests, values[0], time.Now())
		}
	}
	return resilience.Decision{Retry: true}
}
