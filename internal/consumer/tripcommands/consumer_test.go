package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type handlerFunc func(context.Context, model.CreateTripCommand) (bool, error)

func (f handlerFunc) Execute(ctx context.Context, cmd model.CreateTripCommand) (bool, error) {
	return f(ctx, cmd)
}

func testConsumer(t *testing.T, handler handlerFunc, opts ...sdktrace.TracerProviderOption) *Consumer {
	t.Helper()
	cfg := Config{Brokers: []string{"127.0.0.1:1"}, CommandsTopic: "commands", DLQTopic: "dead", Group: "group", MaxPartitions: 2, MaxPollRecords: 10, PublishTimeout: time.Second, PollTimeout: time.Second, CommitTimeout: time.Second, LagInterval: time.Minute}
	c, err := NewConsumer(cfg, handler, slog.New(slog.DiscardHandler), sdktrace.NewTracerProvider(opts...).Tracer("test"), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type fakeBroker struct {
	mu         sync.Mutex
	committed  []*kgo.Record
	dlq        []*kgo.Record
	failCommit *kgo.Record
	failDLQ    error
	released   int
}

func (b *fakeBroker) Produce(_ context.Context, r *kgo.Record, ack func(*kgo.Record, error)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.dlq = append(b.dlq, r)
	ack(r, b.failDLQ)
}

func (b *fakeBroker) CommitRecords(_ context.Context, records ...*kgo.Record) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if records[0] == b.failCommit {
		return errors.New("generation lost")
	}
	b.committed = append(b.committed, records...)
	return nil
}
func (b *fakeBroker) AllowRebalance() { b.released++ }

func record(p int32, offset int64) *kgo.Record {
	return &kgo.Record{Topic: "commands", Key: []byte(driver), Value: []byte(body), Partition: p, Offset: offset}
}

func fetch(records ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "commands", Partitions: []kgo.FetchPartition{{Records: records}}}}}}
}

func TestPartialBatch(t *testing.T) {
	for _, failure := range []string{"none", "commit", "dlq"} {
		t.Run(failure, func(t *testing.T) {
			first, bad, last := record(0, 20), record(0, 21), record(0, 22)
			bad.Value = []byte("!")
			b := new(fakeBroker)
			switch failure {
			case "commit":
				b.failCommit = bad
			case "dlq":
				b.failDLQ = errors.New("offline")
			}
			handled := 0
			c := testConsumer(t, func(context.Context, model.CreateTripCommand) (bool, error) { handled++; return handled > 1, nil })
			err := c.batch(t.Context(), t.Context(), b, append(fetch(first), fetch(bad, last)...))
			if b.released != 1 || len(b.dlq) != 1 {
				t.Fatalf("released=%d DLQ=%d", b.released, len(b.dlq))
			}
			if failure == "none" {
				if err != nil || handled != 2 || !slices.Equal(b.committed, []*kgo.Record{first, bad, last}) {
					t.Fatalf("handled=%d commits=%v err=%v", handled, b.committed, err)
				}
			} else if err == nil || handled != 1 || !slices.Equal(b.committed, []*kgo.Record{first}) {
				t.Fatalf("advanced past failure: handled=%d commits=%v err=%v", handled, b.committed, err)
			}
		})
	}
}

func TestPartitionProgressAndDrain(t *testing.T) {
	poll, stop := context.WithCancel(t.Context())
	defer stop()
	started := make(chan struct{}, 2)
	c := testConsumer(t, func(ctx context.Context, _ model.CreateTripCommand) (bool, error) {
		started <- struct{}{}
		select {
		case <-poll.Done():
			return false, ctx.Err()
		case <-time.After(2 * time.Second):
			return false, errors.New("partitions serialized")
		}
	})
	b := new(fakeBroker)
	done := make(chan error, 1)
	go func() {
		done <- c.batch(poll, t.Context(), b, fetch(record(0, 1), record(0, 2), record(1, 1), record(1, 2)))
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("blocked by other partition")
		}
	}
	stop()
	if err := <-done; err != nil || len(b.committed) != 2 || len(b.dlq) != 0 || b.released != 1 {
		t.Fatalf("drain: %+v %v", b, err)
	}
	for _, r := range b.committed {
		if r.Offset != 1 {
			t.Fatal("processed new work after shutdown")
		}
	}
}

func TestDLQPreservesWireValues(t *testing.T) {
	for _, value := range [][]byte{nil, {}, {0xff, 0x00}} {
		r := record(4, 27)
		r.Value, r.Key = value, value
		r.Headers = []kgo.RecordHeader{{Key: "a", Value: nil}, {Key: "a", Value: []byte{}}}
		d := deadLetter("dead", r, "invalid_command", errors.New("invalid"))
		if d.Topic != "dead" || !reflect.DeepEqual(r.Value, d.Value) || !reflect.DeepEqual(r.Key, d.Key) || !reflect.DeepEqual(r.Headers, d.Headers[:2]) {
			t.Fatal("wire data changed")
		}
		headers := map[string]string{}
		for _, h := range d.Headers[2:] {
			headers[h.Key] = string(h.Value)
		}
		if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
			t.Fatal(err)
		}
		delete(headers, "dlq.occurred_at")
		want := map[string]string{"dlq.reason": "invalid_command", "dlq.error": "invalid", "dlq.original_topic": "commands", "dlq.original_partition": "4", "dlq.original_offset": "27"}
		if !reflect.DeepEqual(want, headers) {
			t.Fatal(headers)
		}
	}
}

func TestTraceAcrossProcessingFailure(t *testing.T) {
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	r := record(0, 1)
	r.Headers = []kgo.RecordHeader{{Key: "traceparent", Value: []byte(parent)}}
	recorder := tracetest.NewSpanRecorder()
	var handlerSpan trace.SpanContext
	c := testConsumer(t, func(ctx context.Context, _ model.CreateTripCommand) (bool, error) {
		handlerSpan = trace.SpanContextFromContext(ctx)
		return false, errors.New("driver busy")
	}, sdktrace.WithSpanProcessor(recorder))
	b := new(fakeBroker)
	if err := c.consume(t.Context(), b, r); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 2 || spans[1].Name() != "consume" || spans[1].Parent().SpanID().String() != "00f067aa0ba902b7" || !spans[1].SpanContext().Equal(handlerSpan) {
		t.Fatal("consumer trace broken")
	}
	if spans[0].Name() != "publish" || !spans[0].Parent().Equal(handlerSpan) {
		t.Fatal("DLQ publish detached from consume")
	}
	headers := b.dlq[0].Headers
	last := headers[len(headers)-1]
	want := "00-" + handlerSpan.TraceID().String() + "-" + spans[0].SpanContext().SpanID().String() + "-01"
	if string(headers[0].Value) != parent || last.Key != "traceparent" || string(last.Value) != want {
		t.Fatalf("trace headers %+v", headers)
	}
}

func TestSafeDiagnosticsAndHandlerRecovery(t *testing.T) {
	const sensitive = "must-not-be-exported"
	calls := 0
	c := testConsumer(t, func(context.Context, model.CreateTripCommand) (bool, error) {
		calls++
		switch calls {
		case 1:
			panic(sensitive)
		case 2:
			return false, errors.New(sensitive)
		}
		return false, nil
	})
	bad := record(0, 0)
	bad.Value = []byte(strings.Replace(body, "2026-08-24T12:00:00Z", strings.Repeat(sensitive, 1000), 1))
	b := new(fakeBroker)
	if err := c.batch(t.Context(), t.Context(), b, fetch(bad, record(0, 1), record(0, 2), record(0, 3))); err != nil {
		t.Fatal(err)
	}
	if len(b.committed) != 4 || len(b.dlq) != 3 {
		t.Fatalf("committed=%d dlq=%d", len(b.committed), len(b.dlq))
	}
	for _, r := range b.dlq {
		for _, h := range r.Headers {
			if h.Key == "dlq.error" && (len(h.Value) > 100 || strings.Contains(string(h.Value), sensitive)) {
				t.Fatal("unsafe diagnostic")
			}
		}
	}
}

type delayedBroker struct {
	*fakeBroker
	pending chan func(*kgo.Record, error)
}

func (b delayedBroker) Produce(_ context.Context, _ *kgo.Record, ack func(*kgo.Record, error)) {
	b.pending <- ack
}

func TestRebalanceWaitsForDLQAck(t *testing.T) {
	c := testConsumer(t, func(context.Context, model.CreateTripCommand) (bool, error) {
		return false, errors.New("db unavailable")
	})
	b := delayedBroker{fakeBroker: new(fakeBroker), pending: make(chan func(*kgo.Record, error))}
	done := make(chan error, 1)
	r := record(0, 7)
	go func() { done <- c.batch(t.Context(), t.Context(), b, fetch(r)) }()
	select {
	case ack := <-b.pending:
		if len(b.committed) != 0 || b.released != 0 {
			t.Fatal("released before acknowledgement")
		}
		ack(nil, nil)
	case <-time.After(2 * time.Second):
		t.Fatal("DLQ not attempted")
	}
	if err := <-done; err != nil || b.released != 1 || !slices.Equal(b.committed, []*kgo.Record{r}) {
		t.Fatalf("ack: %+v %v", b, err)
	}
}

func TestRunOfflineAndShutdown(t *testing.T) {
	c := testConsumer(t, func(context.Context, model.CreateTripCommand) (bool, error) { return false, nil })
	done := make(chan error, 1)
	go func() { done <- c.Run(t.Context()) }()
	select {
	case err := <-done:
		t.Fatalf("offline broker stopped consumer: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
