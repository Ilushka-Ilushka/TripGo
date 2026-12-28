// Package kafka owns broker connections and the shared wire-level publisher.
package kafka

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/infra/resilience"
)

type Config struct {
	Brokers                                                 []string
	EventsTopic, CommandsTopic, DLQTopic, Group             string
	PublishTimeout, CommitTimeout, PollTimeout, LagInterval time.Duration
	MaxPartitions, MaxPollRecords                           int
	PublishAttemptTimeout                                   time.Duration
	Retry                                                   *resilience.Retry
}

func clientOptions(cfg Config) []kgo.Opt {
	// Give each application attempt one wire try. Idempotent mode can
	// override this limit on ambiguous delivery to preserve sequence numbers.
	// Redeliveries instead retain the same application-level event ID.
	return []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...), kgo.MaxBufferedRecords(256), kgo.MaxBufferedBytes(4 << 20),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(1), kgo.UnknownTopicRetries(0),
	}
}

func NewGroup(cfg Config) (*kgo.Client, error) {
	if len(cfg.Brokers) == 0 || cfg.CommandsTopic == "" || cfg.Group == "" || cfg.DLQTopic == "" || cfg.DLQTopic == cfg.CommandsTopic {
		return nil, errors.New("invalid Kafka group or topics")
	}
	opts := append(clientOptions(cfg), kgo.ConsumerGroup(cfg.Group), kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.FetchMaxBytes(4<<20), kgo.FetchMaxPartitionBytes(1<<20), kgo.MaxConcurrentFetches(2),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	return kgo.NewClient(opts...)
}

type Sender interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}

type Publisher struct {
	timeout        time.Duration
	attemptTimeout time.Duration
	retry          *resilience.Retry
	tracer         trace.Tracer
	duration       metric.Float64Histogram
}

func NewPublisher(cfg Config, tracer trace.Tracer, meter metric.Meter) (Publisher, error) {
	if cfg.PublishTimeout <= 0 || cfg.PublishAttemptTimeout > cfg.PublishTimeout || cfg.PublishAttemptTimeout < 0 || (cfg.Retry != nil && cfg.PublishAttemptTimeout == 0) {
		return Publisher{}, errors.New("invalid Kafka publication budget")
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	return Publisher{timeout: cfg.PublishTimeout, attemptTimeout: cfg.PublishAttemptTimeout, retry: cfg.Retry, tracer: tracer, duration: duration}, err
}

// Publish only succeeds on a broker acknowledgement. A deadline expiring in
// flight is an uncertain outcome, never permission to commit a source offset.
func (p Publisher) Publish(ctx context.Context, client Sender, r *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	dest := attribute.String("messaging.destination.name", r.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(dest))
	defer span.End()
	start := time.Now()
	defer func() { p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(dest)) }()
	headers := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, headers)
	template := *r
	template.Headers = slices.Clone(r.Headers)
	// Kafka allows repeated keys. Preserve original headers on dead letters;
	// consumers should read the last traceparent as the immediate parent.
	for key, value := range headers {
		template.Headers = append(template.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	attempt := func(ctx context.Context) error { return sendOnce(ctx, client, &template) }
	var err error
	if p.retry == nil {
		err = attempt(ctx)
	} else {
		err = p.retry.Do(ctx, "kafka", p.attemptTimeout, classify, attempt)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
	}
	return err
}

func sendOnce(ctx context.Context, client Sender, template *kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// The client may retain and mutate a record even after our timeout.
	// A late callback must never satisfy the next attempt's acknowledgement.
	r := *template
	r.Key = slices.Clone(template.Key)
	r.Value = slices.Clone(template.Value)
	r.Headers = slices.Clone(template.Headers)
	for i := range r.Headers {
		r.Headers[i].Value = slices.Clone(template.Headers[i].Value)
	}
	ack := make(chan error, 1)
	client.Produce(ctx, &r, func(_ *kgo.Record, err error) { ack <- err })
	select {
	case err := <-ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func classify(err error) resilience.Decision {
	if errors.Is(err, context.Canceled) || errors.Is(err, kerr.CorruptMessage) {
		return resilience.Decision{}
	}
	var brokerErr *kerr.Error
	if errors.As(err, &brokerErr) {
		return resilience.Decision{Retry: kerr.IsRetriable(err)}
	}
	for _, cause := range []error{
		context.DeadlineExceeded, kgo.ErrRecordTimeout, kgo.ErrRecordRetries, kgo.ErrMaxBuffered,
		syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EPIPE, io.EOF, io.ErrUnexpectedEOF,
	} {
		if errors.Is(err, cause) {
			return resilience.Decision{Retry: true}
		}
	}
	var network net.Error
	return resilience.Decision{Retry: errors.As(err, &network) && network.Timeout()}
}
