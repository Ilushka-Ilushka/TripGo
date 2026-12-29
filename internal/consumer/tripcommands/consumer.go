package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/Ilushka-Ilushka/TripGo/internal/infra/kafka"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Config = kafka.Config

type Handler interface {
	Execute(context.Context, model.CreateTripCommand) (duplicate bool, err error)
}

type Consumer struct {
	cfg       Config
	handler   Handler
	log       *slog.Logger
	tracer    trace.Tracer
	publisher kafka.Publisher
	consumed  metric.Int64Counter
	lag       metric.Int64Gauge

	mu          sync.Mutex
	closed      bool
	stop, abort context.CancelFunc
	done        chan struct{}
}

func NewConsumer(cfg Config, handler Handler, log *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Consumer, error) {
	if cfg.MaxPartitions <= 0 || cfg.MaxPollRecords <= 0 || cfg.PublishTimeout <= 0 || cfg.CommitTimeout <= 0 || cfg.PollTimeout <= 0 || cfg.LagInterval <= 0 || handler == nil {
		return nil, errors.New("invalid Kafka consumer config")
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	lag, err := meter.Int64Gauge("tripgo.consumer.lag", metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	pub, err := kafka.NewPublisher(cfg.PublishTimeout, tracer, meter)
	if err != nil {
		return nil, err
	}
	return &Consumer{cfg: cfg, handler: handler, log: log, tracer: tracer, publisher: pub, consumed: consumed, lag: lag, done: make(chan struct{})}, nil
}

// Run owns one group generation at a time. Stop polling immediately on
// shutdown but let active records complete until the drain deadline.
func (c *Consumer) Run(ctx context.Context) error {
	c.mu.Lock()
	if c.closed || c.stop != nil {
		c.mu.Unlock()
		return nil
	}
	poll, stop := context.WithCancel(ctx)
	work, abort := context.WithCancel(context.WithoutCancel(ctx))
	c.stop, c.abort = stop, abort
	c.mu.Unlock()
	defer close(c.done)
	defer stop()
	defer abort()
	c.log.InfoContext(ctx, "trip command consumer started")
	defer c.log.InfoContext(ctx, "trip command consumer stopped")
	for poll.Err() == nil {
		client, err := kafka.NewGroup(c.cfg)
		if err != nil {
			return err
		}
		err = c.session(poll, work, client)
		// A failed commit or DLQ leaves fetched offsets ahead of durable ones.
		// Discard all buffered state and rejoin from the broker's committed offsets.
		if poll.Err() != nil {
			break
		}
		c.log.ErrorContext(ctx, "rejoining trip command group", "error", err)
		select {
		case <-poll.Done():
		case <-time.After(c.cfg.PollTimeout):
		}
	}
	return nil
}

func (c *Consumer) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	stop, abort := c.stop, c.abort
	c.mu.Unlock()
	if stop == nil {
		return nil
	}
	stop()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		abort()
		return ctx.Err()
	}
}

func (c *Consumer) session(poll, work context.Context, client *kgo.Client) error {
	ctx, cancel := context.WithCancel(poll)
	done := make(chan struct{})
	go func() { defer close(done); c.monitorLag(ctx, client) }()
	defer func() {
		cancel()
		<-done
		leave, stop := context.WithTimeout(work, c.cfg.CommitTimeout)
		defer stop()
		if err := client.LeaveGroupContext(leave); err != nil {
			c.log.WarnContext(work, "leave command group", "error", err)
		}
		client.Close()
	}()
	for poll.Err() == nil {
		fetchCtx, stop := context.WithTimeout(poll, c.cfg.PollTimeout)
		fetches := client.PollRecords(fetchCtx, c.cfg.MaxPollRecords)
		stop()
		if err := c.batch(poll, work, client, fetches); err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) monitorLag(ctx context.Context, client *kgo.Client) {
	ticker := time.NewTicker(c.cfg.LagInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		sample, cancel := context.WithTimeout(ctx, c.cfg.CommitTimeout)
		lag, err := kafka.GroupLag(sample, client, c.cfg.CommandsTopic, c.cfg.Group)
		cancel()
		if err == nil {
			c.lag.Record(ctx, lag)
		} else if ctx.Err() == nil {
			c.log.WarnContext(ctx, "cannot measure command group lag", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type broker interface {
	kafka.Sender
	CommitRecords(context.Context, ...*kgo.Record) error
	AllowRebalance()
}

func (c *Consumer) batch(poll, work context.Context, client broker, fetches kgo.Fetches) error {
	defer client.AllowRebalance()
	partitions := make(map[int32][]*kgo.Record)
	fetches.EachRecord(func(r *kgo.Record) { partitions[r.Partition] = append(partitions[r.Partition], r) })
	var workers errgroup.Group
	workers.SetLimit(c.cfg.MaxPartitions)
	for _, records := range partitions {
		workers.Go(func() error {
			for _, r := range records {
				if poll.Err() != nil {
					return nil
				}
				if err := c.consume(work, client, r); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := workers.Wait(); err != nil {
		return err
	}
	for _, e := range fetches.Errors() {
		if !errors.Is(e.Err, context.DeadlineExceeded) {
			return e.Err
		}
	}
	return nil
}
