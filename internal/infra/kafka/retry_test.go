package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/infra/resilience"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type testClock struct {
	now   time.Time
	waits []time.Duration
}

func (c *testClock) Now() time.Time { return c.now }

func (c *testClock) Wait(ctx context.Context, d time.Duration) error {
	c.now = c.now.Add(d)
	c.waits = append(c.waits, d)
	return ctx.Err()
}

func retryProducer(t *testing.T, clock *testClock) *Producer {
	t.Helper()
	meter := noop.NewMeterProvider().Meter("test")
	log := slog.New(slog.DiscardHandler)
	policy, err := resilience.NewWithClock(resilience.Config{MaxAttempts: 3, Initial: time.Second, Max: 4 * time.Second, Multiplier: 2}, meter, log, clock)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Brokers: []string{"127.0.0.1:1"}, EventsTopic: "events", Retry: policy, PublishTimeout: 10 * time.Second, PublishAttemptTimeout: time.Second}
	p, err := NewProducer(cfg, log, sdktrace.NewTracerProvider().Tracer("test"), meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return p
}

func TestRetryPreservesEventAndTrace(t *testing.T) {
	clock := &testClock{now: time.Now()}
	p := retryProducer(t, clock)
	event := model.TripCompletedEvent{EventID: uuid.New(), TripID: uuid.New()}
	var attempts []*kgo.Record
	send := senderFunc(func(ctx context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > time.Second {
			t.Fatal("missing attempt timeout")
		}
		attempts = append(attempts, r)
		switch len(attempts) {
		case 1:
			ack(r, context.DeadlineExceeded)
		case 2:
			ack(r, kerr.LeaderNotAvailable)
		default:
			ack(r, nil)
		}
	})
	if err := p.publish(t.Context(), send, event); err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 3 || !slices.Equal(clock.waits, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("attempts=%d waits=%v", len(attempts), clock.waits)
	}
	first := attempts[0]
	for _, r := range attempts[1:] {
		if r == first || !reflect.DeepEqual(r, first) || &r.Headers[0] == &first.Headers[0] || &r.Headers[0].Value[0] == &first.Headers[0].Value[0] || &r.Key[0] == &first.Key[0] || &r.Value[0] == &first.Value[0] {
			t.Fatal("attempts must have independent, identical records")
		}
	}
	headers := map[string]string{}
	for _, h := range first.Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["event_id"] != event.EventID.String() || string(first.Key) != event.TripID.String() || headers["traceparent"] == "" {
		t.Fatal(headers)
	}
}

func TestPublicationBudgetAndCancellation(t *testing.T) {
	clock := &testClock{now: time.Now()}
	p := retryProducer(t, clock)
	calls := 0
	fail := senderFunc(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
		calls++
		ack(r, kerr.NetworkException)
	})
	record := &kgo.Record{Topic: "dlq"}
	err := p.publisher.Publish(t.Context(), fail, record)
	if !errors.Is(err, kerr.NetworkException) || calls != 3 {
		t.Fatalf("attempt limit: calls=%d err=%v", calls, err)
	}
	calls = 0
	clock.now = time.Now()
	ctx, cancel := context.WithDeadline(t.Context(), clock.now.Add(2500*time.Millisecond))
	defer cancel()
	err = p.publisher.Publish(ctx, fail, record)
	if !errors.Is(err, kerr.NetworkException) || calls != 2 {
		t.Fatalf("caller budget: calls=%d err=%v", calls, err)
	}
	cancel()
	if err = p.publisher.Publish(ctx, fail, record); !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatalf("canceled: calls=%d err=%v", calls, err)
	}
}

func TestLateDLQAckCannotCommitNextAttempt(t *testing.T) {
	clock := &testClock{now: time.Now()}
	p := retryProducer(t, clock)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var late func(*kgo.Record, error)
	var previous *kgo.Record
	record := &kgo.Record{Topic: "dead", Key: []byte{}, Value: nil, Headers: []kgo.RecordHeader{{Key: "original", Value: []byte("abc")}}}
	err := p.publisher.Publish(ctx, senderFunc(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
		previous, late = r, ack
		cancel()
	}), record)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	err = p.publisher.Publish(t.Context(), senderFunc(func(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
		previous.Headers[0].Value[0] = '!'
		late(previous, nil)
		if string(r.Headers[0].Value) != "abc" || r.Key == nil || r.Value != nil {
			t.Fatal("DLQ data not isolated")
		}
		ack(r, kerr.TopicAuthorizationFailed)
	}), record)
	if !errors.Is(err, kerr.TopicAuthorizationFailed) || len(clock.waits) > 0 {
		t.Fatalf("late ack or permanent failure mishandled: %v", err)
	}
}

func TestKafkaClassification(t *testing.T) {
	for _, err := range []error{kerr.RequestTimedOut, kerr.NetworkException, context.DeadlineExceeded, kgo.ErrRecordTimeout, kgo.ErrRecordRetries, syscall.ECONNRESET} {
		if !classify(fmt.Errorf("publish: %w", err)).Retry {
			t.Errorf("expected transient: %v", err)
		}
	}
	for _, err := range []error{kerr.InvalidRequest, kerr.CorruptMessage, kerr.TopicAuthorizationFailed, kerr.ClusterAuthorizationFailed, kerr.MessageTooLarge, context.Canceled, kgo.ErrClientClosed, errors.New("other")} {
		if classify(fmt.Errorf("publish: %w", err)).Retry {
			t.Errorf("expected permanent: %v", err)
		}
	}
}
