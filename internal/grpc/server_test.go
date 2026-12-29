package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	pb "github.com/Ilushka-Ilushka/TripGo/internal/generated/trip/v1"
	transport "github.com/Ilushka-Ilushka/TripGo/internal/grpc"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fixture struct {
	ctx         context.Context
	conn        *grpc.ClientConn
	client      pb.TripServiceClient
	create      *MockCreator
	get, finish *MockByID
	save        *MockSaver
	list        *MockLister
	spans       *tracetest.SpanRecorder
	reader      *sdkmetric.ManualReader
}

func setup(t *testing.T) *fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	f := &fixture{ctx: ctx, create: NewMockCreator(ctrl), get: NewMockByID(ctrl), finish: NewMockByID(ctrl), save: NewMockSaver(ctrl), list: NewMockLister(ctrl), spans: tracetest.NewSpanRecorder(), reader: sdkmetric.NewManualReader()}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(f.spans))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))
	server := transport.New(transport.Actions{Create: f.create, Get: f.get, Finish: f.finish, SavePosition: f.save, ListPositions: f.list}, slog.New(slog.NewTextHandler(io.Discard, nil)), tp, mp)
	if _, ok := server.GetServiceInfo()["grpc.reflection.v1.ServerReflection"]; !ok {
		t.Fatal("missing reflection")
	}
	l := bufconn.Listen(1 << 20)
	go func() {
		if err := server.Serve(l); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	}()
	t.Cleanup(server.GracefulStop)
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	f.conn = conn
	f.client = pb.NewTripServiceClient(conn)
	return f
}

func TestRoundTrip(t *testing.T) {
	f := setup(t)
	at := time.Unix(12345, 678).UTC()
	id := uuid.New()
	data := model.TripData{UserID: uuid.New(), DriverID: uuid.New(), Start: model.Coordinates{Latitude: -12, Longitude: 30}, End: model.Coordinates{Latitude: 22, Longitude: 44}, Price: 1 << 40}
	active := model.Trip{ID: id, Data: data, StartedAt: at, Status: trip.StatusActive}
	start := &pb.Coordinates{Latitude: -12, Longitude: 30}
	end := &pb.Coordinates{Latitude: 22, Longitude: 44}
	want := &pb.Trip{Id: id.String(), UserId: data.UserID.String(), DriverId: data.DriverID.String(), StartPoint: start, EndPoint: end, Price: data.Price, Status: pb.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(at)}
	f.create.EXPECT().Execute(gomock.Any(), data).Return(active, nil)
	got, err := f.client.CreateTrip(f.ctx, &pb.CreateTripRequest{UserId: want.UserId, DriverId: want.DriverId, StartPoint: start, EndPoint: end, Price: data.Price})
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("create: %v %v", got, err)
	}
	f.get.EXPECT().Execute(gomock.Any(), id).Return(active, nil)
	got, err = f.client.GetTrip(f.ctx, &pb.GetTripRequest{TripId: id.String()})
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("get: %v %v", got, err)
	}
	p := model.Position{TripID: id, Coordinates: data.Start, RecordedAt: at}
	saved := p
	saved.ID = 1 << 42
	f.save.EXPECT().Execute(gomock.Any(), p).Return(saved, nil)
	pos, err := f.client.AddPosition(f.ctx, &pb.AddPositionRequest{TripId: id.String(), Coordinates: start, RecordedAt: timestamppb.New(at)})
	expected := &pb.Position{Id: saved.ID, TripId: id.String(), Coordinates: start, RecordedAt: timestamppb.New(at)}
	if err != nil || !proto.Equal(pos, expected) {
		t.Fatalf("save: %v %v", pos, err)
	}
	before, after := saved, saved
	before.RecordedAt = at.Add(-time.Second)
	after.RecordedAt = at.Add(time.Second)
	f.list.EXPECT().Execute(gomock.Any(), id).Return([]model.Position{before, saved, after}, nil)
	result, err := f.client.ListPositions(f.ctx, &pb.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(at), To: timestamppb.New(after.RecordedAt), Limit: 1})
	if err != nil || len(result.Positions) != 1 || !proto.Equal(result.Positions[0], expected) {
		t.Fatalf("list: %v %v", result, err)
	}
	completed := active
	completed.Status = trip.StatusCompleted
	completed.FinishedAt = &after.RecordedAt
	completed.LastPositionAt = &at
	f.finish.EXPECT().Execute(gomock.Any(), id).Return(completed, nil)
	want.Status = pb.TripStatus_TRIP_STATUS_COMPLETED
	want.FinishedAt = timestamppb.New(after.RecordedAt)
	want.LastPositionAt = timestamppb.New(at)
	got, err = f.client.FinishTrip(f.ctx, &pb.FinishTripRequest{TripId: id.String()})
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("finish: %v %v", got, err)
	}
}

func TestEveryMethodMapsWrappedErrors(t *testing.T) {
	f := setup(t)
	id := uuid.NewString()
	for code, cause := range map[codes.Code]error{
		codes.Canceled: context.Canceled, codes.DeadlineExceeded: context.DeadlineExceeded,
		codes.InvalidArgument: &trip.ValidationError{}, codes.NotFound: trip.ErrTripNotFound, codes.FailedPrecondition: trip.ErrTripCompleted, codes.AlreadyExists: trip.ErrDriverBusy, codes.Internal: errors.New("database failure"),
	} {
		wrapped := fmt.Errorf("private: %w", cause)
		f.create.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(model.Trip{}, wrapped)
		f.get.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(model.Trip{}, wrapped)
		f.finish.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(model.Trip{}, wrapped)
		f.save.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(model.Position{}, wrapped)
		f.list.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(nil, wrapped)
		_, err := f.client.CreateTrip(f.ctx, &pb.CreateTripRequest{UserId: id, DriverId: id, StartPoint: &pb.Coordinates{}, EndPoint: &pb.Coordinates{}})
		checkCode(t, code, err)
		_, err = f.client.GetTrip(f.ctx, &pb.GetTripRequest{TripId: id})
		checkCode(t, code, err)
		_, err = f.client.FinishTrip(f.ctx, &pb.FinishTripRequest{TripId: id})
		checkCode(t, code, err)
		_, err = f.client.AddPosition(f.ctx, &pb.AddPositionRequest{TripId: id, Coordinates: &pb.Coordinates{}, RecordedAt: timestamppb.Now()})
		checkCode(t, code, err)
		_, err = f.client.ListPositions(f.ctx, &pb.ListPositionsRequest{TripId: id})
		checkCode(t, code, err)
	}
}

func checkCode(t *testing.T, want codes.Code, err error) {
	t.Helper()
	if status.Code(err) != want || strings.Contains(status.Convert(err).Message(), "private") {
		t.Fatalf("want sanitized %s, got %v", want, err)
	}
}

func TestMalformedInputs(t *testing.T) {
	f := setup(t)
	id := uuid.NewString()
	bad := &timestamppb.Timestamp{Nanos: -1}
	_, err := f.client.CreateTrip(f.ctx, &pb.CreateTripRequest{UserId: id, DriverId: id, StartPoint: &pb.Coordinates{}})
	checkCode(t, codes.InvalidArgument, err)
	_, err = f.client.GetTrip(f.ctx, &pb.GetTripRequest{TripId: "bad"})
	checkCode(t, codes.InvalidArgument, err)
	_, err = f.client.FinishTrip(f.ctx, &pb.FinishTripRequest{})
	checkCode(t, codes.InvalidArgument, err)
	for _, r := range []*pb.AddPositionRequest{{TripId: id, RecordedAt: timestamppb.Now()}, {TripId: id, Coordinates: &pb.Coordinates{}}, {TripId: id, Coordinates: &pb.Coordinates{}, RecordedAt: bad}} {
		_, err = f.client.AddPosition(f.ctx, r)
		checkCode(t, codes.InvalidArgument, err)
	}
	for _, r := range []*pb.ListPositionsRequest{{TripId: id, From: bad}, {TripId: id, To: bad}, {TripId: id, Limit: -1}, {TripId: id, From: timestamppb.Now(), To: &timestamppb.Timestamp{}}} {
		_, err = f.client.ListPositions(f.ctx, r)
		checkCode(t, codes.InvalidArgument, err)
	}
}

func TestEmptyRequests(t *testing.T) {
	f := setup(t)
	_, err := f.client.CreateTrip(f.ctx, nil)
	checkCode(t, codes.InvalidArgument, err)
	_, err = f.client.GetTrip(f.ctx, nil)
	checkCode(t, codes.InvalidArgument, err)
	_, err = f.client.FinishTrip(f.ctx, nil)
	checkCode(t, codes.InvalidArgument, err)
	_, err = f.client.AddPosition(f.ctx, nil)
	checkCode(t, codes.InvalidArgument, err)
	_, err = f.client.ListPositions(f.ctx, nil)
	checkCode(t, codes.InvalidArgument, err)
}

func TestRecoveredPanicAndTelemetry(t *testing.T) {
	f := setup(t)
	f.get.EXPECT().Execute(gomock.Any(), gomock.Any()).Do(func(context.Context, uuid.UUID) { panic("private") })
	const tx = "4bf92f3577b34da6a3ce929d0e0e4736"
	ctx := metadata.AppendToOutgoingContext(f.ctx, "traceparent", "00-"+tx+"-00f067aa0ba902b7-01")
	_, err := f.client.GetTrip(ctx, &pb.GetTripRequest{TripId: uuid.NewString()})
	checkCode(t, codes.Internal, err)
	spans := f.spans.Started()
	if len(spans) != 1 || spans[0].SpanContext().TraceID().String() != tx {
		t.Fatal("missing trace context")
	}
	var rm metricdata.ResourceMetrics
	if err = f.reader.Collect(f.ctx, &rm); err != nil {
		t.Fatal(err)
	}
	histogram := rm.ScopeMetrics[0].Metrics[0]
	point := histogram.Data.(metricdata.Histogram[float64]).DataPoints[0]
	method, _ := point.Attributes.Value("rpc.method")
	code, _ := point.Attributes.Value("rpc.grpc.status_code")
	if histogram.Name != "rpc.server.duration" || histogram.Unit != "s" || method.AsString() != "GetTrip" || code.AsInt64() != int64(codes.Internal) {
		t.Fatalf("wrong metric %v", histogram)
	}
	health, err := healthpb.NewHealthClient(f.conn).Check(f.ctx, &healthpb.HealthCheckRequest{Service: pb.TripService_ServiceDesc.ServiceName})
	if err != nil || health.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health %v %v", health, err)
	}
}
