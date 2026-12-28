package push_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/Ilushka-Ilushka/TripGo/internal/gateway/push"
	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/push/v1"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/resilience"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type clock struct {
	now   time.Time
	waits []time.Duration
}

func (c *clock) Now() time.Time { return c.now }
func (c *clock) Wait(ctx context.Context, d time.Duration) error {
	c.waits = append(c.waits, d)
	c.now = c.now.Add(d)
	return ctx.Err()
}

func policy(t *testing.T, attempts, burst int, clk *clock) push.Policy {
	t.Helper()
	meter := noop.NewMeterProvider().Meter("test")
	r, err := resilience.NewWithClock(resilience.Config{MaxAttempts: attempts, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}, meter, slog.Default(), clk)
	if err != nil {
		t.Fatal(err)
	}
	b, err := resilience.NewBucket(0.001, burst, meter, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	return push.Policy{Retry: r, Bucket: b, AttemptTimeout: time.Second}
}

type endpoint struct {
	pb.UnimplementedPushServiceServer
	handle func(context.Context, *pb.SendPushRequest) error
}

func (e *endpoint) SendPush(ctx context.Context, r *pb.SendPushRequest) (*pb.SendPushResponse, error) {
	return &pb.SendPushResponse{}, e.handle(ctx, r)
}

func serve(t *testing.T, handle func(context.Context, *pb.SendPushRequest) error) string {
	t.Helper()
	var config net.ListenConfig
	l, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterPushServiceServer(server, &endpoint{handle: handle})
	go func() {
		if err := server.Serve(l); err != nil && err != grpc.ErrServerStopped {
			t.Error(err)
		}
	}()
	t.Cleanup(server.Stop)
	return l.Addr().String()
}

func TestRequestPosition(t *testing.T) {
	trip := model.StaleTrip{DriverID: uuid.New(), TripID: uuid.New()}
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	type call struct {
		request         *pb.SendPushRequest
		address, parent string
	}
	calls := make(chan call, 8)
	replies := make(chan codes.Code, 1)
	addr := serve(t, func(ctx context.Context, r *pb.SendPushRequest) error {
		p, _ := peer.FromContext(ctx)
		parent := strings.Join(metadata.ValueFromIncomingContext(ctx, "traceparent"), "")
		calls <- call{r, p.Addr.String(), parent}
		return status.Error(<-replies, "private server error")
	})
	client, err := push.New(addr, 3*time.Second, tp, mp, log, policy(t, 1, 4, &clock{}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	seen := map[string]bool{}
	var address string
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		replies <- code
		err = client.RequestPosition(t.Context(), trip)
		if status.Code(err) != code {
			t.Fatalf("want %s, got %v", code, err)
		}
		if err != nil && (!strings.Contains(logs.String(), code.String()) || strings.Contains(err.Error(), "private")) {
			t.Fatalf("error %v logs %s", err, logs.String())
		}
		if len(calls) != 1 {
			t.Fatalf("unexpected calls: %d", len(calls))
		}
		c := <-calls
		r := c.request
		if address != "" && address != c.address {
			t.Fatal("channel not reused")
		}
		address = c.address
		if uuid.Validate(r.RequestId) != nil || seen[r.RequestId] || r.RecipientId != trip.DriverID.String() || r.Kind != pb.PushKind_PUSH_KIND_REQUEST_POSITION || r.Data["trip_id"] != trip.TripID.String() {
			t.Fatalf("bad request: %v", r)
		}
		seen[r.RequestId] = true
		spans := recorder.Ended()
		if len(spans) != len(seen) || !strings.Contains(c.parent, spans[len(spans)-1].SpanContext().SpanID().String()) {
			t.Fatalf("traceparent: %s", c.parent)
		}
	}
	assertMetrics(t, reader)
}

func assertMetrics(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	counts := map[int64]uint64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "rpc.client.duration" || m.Unit != "s" {
				continue
			}
			for _, p := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				code, _ := p.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
				method, _ := p.Attributes.Value(attribute.Key("rpc.method"))
				if method.AsString() == "SendPush" {
					counts[code.AsInt64()] += p.Count
				}
			}
		}
	}
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		if counts[int64(code)] != 1 {
			t.Fatalf("counts %v", counts)
		}
	}
}

func TestTimeoutAndCancellation(t *testing.T) {
	addr := serve(t, func(ctx context.Context, _ *pb.SendPushRequest) error { <-ctx.Done(); return ctx.Err() })
	client, err := push.New(addr, 100*time.Millisecond, sdktrace.NewTracerProvider(), noop.NewMeterProvider(), slog.Default(), policy(t, 1, 1, &clock{}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	expired, stop := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer stop()
	if err = client.RequestPosition(expired, model.StaleTrip{}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = client.RequestPosition(ctx, model.StaleTrip{}); status.Code(err) != codes.Canceled || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, addr := range []string{"", "localhost", "localhost:0", "localhost:bad", "https://host:80"} {
		if _, err := push.New(addr, time.Second, nil, nil, nil, push.Policy{}); err == nil {
			t.Errorf("accepted %s", addr)
		}
	}
	if _, err := push.New("localhost:9090", 0, nil, nil, nil, push.Policy{}); err == nil {
		t.Error("accepted zero timeout")
	}
}

func TestRetryHintsAndStableCommand(t *testing.T) {
	hint, err := status.New(codes.ResourceExhausted, "busy").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(150 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	ids := make(chan string, 5)
	var calls atomic.Int32
	addr := serve(t, func(ctx context.Context, r *pb.SendPushRequest) error {
		ids <- r.RequestId
		switch calls.Add(1) {
		case 1:
			if err := grpc.SetHeader(ctx, metadata.Pairs("retry-after", "2")); err != nil {
				t.Error(err)
			}
			return status.Error(codes.ResourceExhausted, "busy")
		case 2:
			return hint.Err()
		case 3:
			if err := grpc.SetTrailer(ctx, metadata.Pairs("grpc-retry-pushback-ms", "70")); err != nil {
				t.Error(err)
			}
			return status.Error(codes.Unavailable, "unavailable")
		case 4:
			return status.Error(codes.DeadlineExceeded, "timeout")
		default:
			return nil
		}
	})
	clk := &clock{now: time.Now()}
	client, err := push.New(addr, 10*time.Second, sdktrace.NewTracerProvider(), noop.NewMeterProvider(), slog.Default(), policy(t, 5, 5, clk))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.RequestPosition(t.Context(), model.StaleTrip{}); err != nil {
		t.Fatal(err)
	}
	want := []time.Duration{2 * time.Second, 150 * time.Millisecond, 70 * time.Millisecond, 8 * time.Millisecond}
	if !slices.Equal(clk.waits, want) || len(ids) != 5 {
		t.Fatalf("waits=%v calls=%d", clk.waits, len(ids))
	}
	id := <-ids
	for range 4 {
		if <-ids != id {
			t.Fatal("request ID changed on retry")
		}
	}
}

func TestPermanentErrorsAndLocalLimit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		code, want codes.Code
		pushback   string
		waits      int
	}{
		{"invalid", codes.InvalidArgument, codes.InvalidArgument, "", 0},
		{"negative pushback", codes.Unavailable, codes.Unavailable, "-1", 0},
		{"exceeds budget", codes.Unavailable, codes.Unavailable, "60000", 0},
		{"token exhausted on retry", codes.Unavailable, codes.ResourceExhausted, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			addr := serve(t, func(ctx context.Context, _ *pb.SendPushRequest) error {
				calls.Add(1)
				if tc.pushback != "" {
					if err := grpc.SetTrailer(ctx, metadata.Pairs("grpc-retry-pushback-ms", tc.pushback)); err != nil {
						t.Error(err)
					}
				}
				return status.Error(tc.code, "failure")
			})
			clk := &clock{now: time.Now()}
			client, err := push.New(addr, 5*time.Second, sdktrace.NewTracerProvider(), noop.NewMeterProvider(), slog.Default(), policy(t, 3, 1, clk))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			err = client.RequestPosition(t.Context(), model.StaleTrip{})
			if status.Code(err) != tc.want || calls.Load() != 1 || len(clk.waits) != tc.waits {
				t.Fatalf("err=%v calls=%d waits=%v", err, calls.Load(), clk.waits)
			}
		})
	}
}
