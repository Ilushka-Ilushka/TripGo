//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/consumer/tripcommands"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/kafka"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	repository "github.com/Ilushka-Ilushka/TripGo/internal/repository/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/create"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/createcommand"
)

type quietMetrics struct{}

func (quietMetrics) TripCreated(context.Context) {}

type (
	applied struct {
		duplicate bool
		err       error
	}
	notifyingHandler struct {
		usecase *createcommand.Usecase
		results chan applied
	}
)

func (h notifyingHandler) Execute(ctx context.Context, cmd model.CreateTripCommand) (bool, error) {
	duplicate, err := h.usecase.Execute(ctx, cmd)
	h.results <- applied{duplicate: duplicate, err: err}
	return duplicate, err
}

func TestBrokerCommandInboxDLQAndFollowingMessage(t *testing.T) {
	url, brokers := os.Getenv("TEST_DATABASE_URL"), os.Getenv("BROKER_BROKERS")
	if url == "" || brokers == "" {
		t.Skip("requires TEST_DATABASE_URL and BROKER_BROKERS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	admin, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.MaxVersions(kversion.V2_8_0()), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	prefix := "tripgo-integration-" + uuid.NewString()
	cfg := kafka.Config{Brokers: strings.Split(brokers, ","), EventsTopic: prefix + "-events", CommandsTopic: prefix + "-commands", DLQTopic: prefix + "-dlq", Group: prefix + "-group", PublishTimeout: 3 * time.Second, CommitTimeout: 3 * time.Second, PollTimeout: 100 * time.Millisecond, LagInterval: 100 * time.Millisecond, MaxPartitions: 2, MaxPollRecords: 10}
	createTopics(t, ctx, admin, []string{cfg.EventsTopic, cfg.CommandsTopic, cfg.DLQTopic})
	firstID, secondID := uuid.New(), uuid.New()
	firstDriver, secondDriver := uuid.New(), uuid.New()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := pool.Exec(cleanup, "DELETE FROM trips WHERE driver_id=$1 OR driver_id=$2", firstDriver, secondDriver); err != nil {
			t.Error(err)
		}
	})
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() {
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	store := repository.New(pool, 3*time.Second)
	tx := transaction.New(pool, 3*time.Second)
	inbox := createcommand.New(store, tx, create.New(store, tx, quietMetrics{}, log))
	results := make(chan applied, 3)
	consumer, err := tripcommands.NewConsumer(cfg, notifyingHandler{usecase: inbox, results: results}, log, tp.Tracer("integration"), mp.Meter("integration"))
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Run(ctx) }()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := consumer.Shutdown(cleanup); err != nil {
			t.Error(err)
		}
		select {
		case err := <-runDone:
			if err != nil {
				t.Error(err)
			}
		case <-cleanup.Done():
			t.Error("consumer did not terminate")
		}
	})
	first := commandJSON(t, firstID, firstDriver)
	malformed := []byte(`{"command_id":123}`)
	records := []*kgo.Record{
		{Topic: cfg.CommandsTopic, Partition: 0, Key: []byte(firstDriver.String()), Value: first},
		{Topic: cfg.CommandsTopic, Partition: 0, Key: []byte(firstDriver.String()), Value: append([]byte(nil), first...)},
		{Topic: cfg.CommandsTopic, Partition: 0, Key: []byte(firstDriver.String()), Value: malformed, Headers: []kgo.RecordHeader{{Key: "x-keep", Value: []byte("yes")}}},
		{Topic: cfg.CommandsTopic, Partition: 0, Key: []byte(secondDriver.String()), Value: commandJSON(t, secondID, secondDriver)},
	}
	for _, record := range records {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: "content-type", Value: []byte("application/json")})
	}
	if err = admin.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	duplicates := 0
	for range 3 {
		select {
		case result := <-results:
			if result.err != nil {
				t.Fatal(result.err)
			}
			if result.duplicate {
				duplicates++
			}
		case <-ctx.Done():
			t.Fatal("command handler timeout", ctx.Err())
		}
	}
	if duplicates != 1 {
		t.Fatalf("duplicate applications=%d", duplicates)
	}
	assertDLQ(t, ctx, cfg, records[2])
	waitCommitted(t, ctx, admin, cfg.Group, cfg.CommandsTopic, 4)
	var trips, inboxRows int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1 OR driver_id=$2", firstDriver, secondDriver).Scan(&trips); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1 OR command_id=$2", firstID, secondID).Scan(&inboxRows); err != nil {
		t.Fatal(err)
	}
	if trips != 2 || inboxRows != 2 {
		t.Fatalf("trips=%d inbox=%d", trips, inboxRows)
	}
	assertConsumptionMetrics(t, ctx, reader)
}

func commandJSON(t *testing.T, id, driver uuid.UUID) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{"command_id": id, "user_id": uuid.New(), "driver_id": driver, "start_point": map[string]float64{"latitude": 0, "longitude": 0}, "end_point": map[string]float64{"latitude": 1, "longitude": 1}, "price": 0, "issued_at": time.Now().UTC(), "future_field": "ignored"})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func createTopics(t *testing.T, ctx context.Context, client *kgo.Client, topics []string) {
	t.Helper()
	request := kmsg.NewPtrCreateTopicsRequest()
	request.TimeoutMillis = 5000
	for _, topic := range topics {
		request.Topics = append(request.Topics, kmsg.CreateTopicsRequestTopic{Topic: topic, NumPartitions: 1, ReplicationFactor: 1})
	}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range response.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.TopicNames = topics
		request.TimeoutMillis = 5000
		if _, err := request.RequestWith(cleanup, client); err != nil {
			t.Error(err)
		}
	})
}

func assertDLQ(t *testing.T, ctx context.Context, cfg kafka.Config, original *kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{cfg.DLQTopic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	fetches := client.PollRecords(ctx, 1)
	if err = fetches.Err(); err != nil {
		t.Fatal(err)
	}
	if fetches.NumRecords() != 1 {
		t.Fatalf("DLQ records=%d", fetches.NumRecords())
	}
	record := fetches.Records()[0]
	headers := map[string]string{}
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if string(record.Key) != string(original.Key) || string(record.Value) != string(original.Value) || headers["x-keep"] != "yes" {
		t.Fatalf("DLQ original message not preserved: %#v", record)
	}
	for _, key := range []string{"dlq.reason", "dlq.error", "dlq.original_topic", "dlq.original_partition", "dlq.original_offset", "dlq.occurred_at"} {
		if headers[key] == "" {
			t.Errorf("missing DLQ header %s", key)
		}
	}
	if headers["dlq.original_topic"] != cfg.CommandsTopic || headers["dlq.original_partition"] != "0" || headers["dlq.original_offset"] != strconv.FormatInt(original.Offset, 10) {
		t.Fatalf("DLQ source headers %#v", headers)
	}
	if _, err = time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
		t.Fatal(err)
	}
}

func waitCommitted(t *testing.T, ctx context.Context, client *kgo.Client, group, topic string, want int64) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		request := kmsg.NewPtrOffsetFetchRequest()
		request.Group = group
		request.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{0}}}
		response, err := request.RequestWith(ctx, client)
		if err == nil && response.ErrorCode == 0 {
			for _, entry := range response.Topics {
				for _, partition := range entry.Partitions {
					if partition.ErrorCode == 0 && partition.Offset == want {
						return
					}
				}
			}
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(fmt.Errorf("durable offset did not reach %d: %w", want, ctx.Err()))
		}
	}
}

func assertConsumptionMetrics(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) {
	t.Helper()
	var resource metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &resource); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	for _, scope := range resource.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "tripgo.commands.consumed" {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("metric type %T", m.Data)
				}
				for _, p := range sum.DataPoints {
					result, _ := p.Attributes.Value(attribute.Key("result"))
					counts[result.AsString()] += p.Value
				}
			}
		}
	}
	if counts["ok"] != 2 || counts["duplicate"] != 1 || counts["dlq"] != 1 {
		t.Fatalf("consume metrics %#v", counts)
	}
}
