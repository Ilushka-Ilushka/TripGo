// Package kafka owns broker connections and the shared wire-level publisher.
package kafka

import (
	"context"
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type Config struct {
	Brokers                                                 []string
	EventsTopic, CommandsTopic, DLQTopic, Group             string
	PublishTimeout, CommitTimeout, PollTimeout, LagInterval time.Duration
	MaxPartitions, MaxPollRecords                           int
}

func NewGroup(cfg Config) (*kgo.Client, error) {
	if len(cfg.Brokers) == 0 || cfg.CommandsTopic == "" || cfg.Group == "" || cfg.DLQTopic == "" || cfg.DLQTopic == cfg.CommandsTopic {
		return nil, errors.New("invalid Kafka group or topics")
	}
	return kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumerGroup(cfg.Group), kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.FetchMaxBytes(4<<20), kgo.FetchMaxPartitionBytes(1<<20), kgo.MaxConcurrentFetches(2),
		kgo.MaxBufferedRecords(256), kgo.MaxBufferedBytes(4<<20),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
}

type Sender interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}

type Publisher struct {
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewPublisher(timeout time.Duration, tracer trace.Tracer, meter metric.Meter) (Publisher, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	return Publisher{timeout: timeout, tracer: tracer, duration: duration}, err
}

// Publish only succeeds on a broker acknowledgement. A deadline expiring in
// flight is an uncertain outcome, never permission to commit a source offset.
func (p Publisher) Publish(ctx context.Context, client Sender, r *kgo.Record) error {
	dest := attribute.String("messaging.destination.name", r.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(dest))
	defer span.End()
	start := time.Now()
	defer func() { p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(dest)) }()
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	headers := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, headers)
	// Kafka allows repeated keys. Preserve original headers on dead letters;
	// consumers should read the last traceparent as the immediate parent.
	for key, value := range headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	ack := make(chan error, 1)
	client.Produce(ctx, r, func(_ *kgo.Record, err error) { ack <- err })
	var err error
	select {
	case err = <-ack:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
	}
	return err
}
