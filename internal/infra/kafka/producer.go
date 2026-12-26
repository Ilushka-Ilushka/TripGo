package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Producer struct {
	client    *kgo.Client
	publisher Publisher
	topic     string
	log       *slog.Logger
	published metric.Int64Counter
}

func NewProducer(cfg Config, log *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Producer, error) {
	if len(cfg.Brokers) == 0 || cfg.EventsTopic == "" || cfg.PublishTimeout <= 0 {
		return nil, errors.New("invalid Kafka producer config")
	}
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	pub, err := NewPublisher(cfg.PublishTimeout, tracer, meter)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.MaxBufferedRecords(256), kgo.MaxBufferedBytes(4<<20))
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, publisher: pub, topic: cfg.EventsTopic, log: log, published: published}, nil
}

func (p *Producer) PublishCompleted(ctx context.Context, event model.TripCompletedEvent) error {
	return p.publish(ctx, p.client, event)
}

func (p *Producer) publish(ctx context.Context, client Sender, event model.TripCompletedEvent) error {
	const eventType = "trip.completed"
	event.EventType = eventType
	event.StartedAt = event.StartedAt.UTC()
	event.FinishedAt = event.FinishedAt.UTC()
	event.OccurredAt = event.OccurredAt.UTC()
	body, err := json.Marshal(event)
	if err == nil {
		err = p.publisher.Publish(ctx, client, &kgo.Record{Topic: p.topic, Key: []byte(event.TripID.String()), Value: body, Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(eventType)}, {Key: "event_id", Value: []byte(event.EventID.String())}, {Key: "content-type", Value: []byte("application/json")},
		}})
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.log.ErrorContext(ctx, "trip event publication failed", "trip_id", event.TripID, "event_id", event.EventID, "error", err)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", eventType), attribute.String("result", result)))
	return err
}

func (p *Producer) Close(ctx context.Context) error {
	err := p.client.Flush(ctx)
	done := make(chan struct{})
	go func() { p.client.Close(); close(done) }()
	select {
	case <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
