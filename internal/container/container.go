// Package container is the sole composition root for concrete service dependencies.
package container

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/Ilushka-Ilushka/TripGo/internal/config"
	"github.com/Ilushka-Ilushka/TripGo/internal/consumer/tripcommands"
	"github.com/Ilushka-Ilushka/TripGo/internal/gateway/push"
	grpctransport "github.com/Ilushka-Ilushka/TripGo/internal/grpc"
	transport "github.com/Ilushka-Ilushka/TripGo/internal/http"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/domainerror"
	listhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/position/list"
	savehandler "github.com/Ilushka-Ilushka/TripGo/internal/http/position/save"
	createhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/create"
	finishhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/finish"
	gethandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/get"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/kafka"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/resilience"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/telemetry"
	outboxrepo "github.com/Ilushka-Ilushka/TripGo/internal/repository/outbox"
	repository "github.com/Ilushka-Ilushka/TripGo/internal/repository/trip"
	listcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/list"
	savecase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/save"
	createcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/create"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/createcommand"
	finishcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/finish"
	getcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/get"
	outboxworker "github.com/Ilushka-Ilushka/TripGo/internal/worker/outbox"
	"github.com/Ilushka-Ilushka/TripGo/internal/worker/positions"
)

type Container struct {
	Server       *http.Server
	Telemetry    *telemetry.Telemetry
	pool         *pgxpool.Pool
	checks       *positions.Pool
	push         *push.Client
	GRPC         *grpc.Server
	grpcListener net.Listener
	consumer     *tripcommands.Consumer
	producer     *kafka.Producer
	outbox       *outboxworker.Worker
}

func New(ctx context.Context, cfg config.Config) (*Container, error) {
	t, err := telemetry.New(ctx, telemetry.Config{
		Endpoint:   cfg.OTLPEndpoint,
		Protocol:   cfg.OTLPProtocol,
		Sampler:    cfg.TracesSampler,
		SamplerArg: cfg.TracesSamplerArg,
		Version:    cfg.Version,
		LogLevel:   cfg.LogLevel.String(),
		InternalError: func(w http.ResponseWriter, r *http.Request) {
			domainerror.Write(w, r, errors.New("request panic"))
		},
	})
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}
	c := &Container{Telemetry: t}
	if err = c.initialize(ctx, cfg); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
		defer cancel()
		return nil, errors.Join(err, c.Close(cleanup))
	}
	return c, nil
}

func (c *Container) initialize(ctx context.Context, cfg config.Config) error {
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	poolConfig.MaxConns = cfg.MaxConns
	poolConfig.MinConns = cfg.MinConns
	poolConfig.MaxConnLifetime = cfg.MaxConnLifetime
	poolConfig.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	poolConfig.ConnConfig.Tracer = c.Telemetry.DBTracer
	startup, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()
	c.pool, err = pgxpool.NewWithConfig(startup, poolConfig)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	if err = c.pool.Ping(startup); err != nil {
		return fmt.Errorf("database startup ping: %w", err)
	}
	repo := repository.New(c.pool, cfg.QueryTimeout)
	tx := transaction.New(c.pool, cfg.QueryTimeout)
	if err = c.Telemetry.RegisterActiveTrips(repo.CountActive); err != nil {
		return fmt.Errorf("register active trips gauge: %w", err)
	}
	log := c.Telemetry.Logger
	policies, err := c.newPolicies(cfg)
	if err != nil {
		return fmt.Errorf("initialize resilience: %w", err)
	}
	tracer := c.Telemetry.TracerProvider.Tracer("trip-service/positions")
	c.push, err = push.New(cfg.PushGRPCAddr, cfg.PushRequestTimeout, c.Telemetry.TracerProvider, c.Telemetry.MeterProvider, log, push.Policy{Retry: policies.retry, Bucket: policies.bucket, AttemptTimeout: cfg.PushAttemptTimeout})
	if err != nil {
		return fmt.Errorf("initialize push gateway: %w", err)
	}
	checks := positions.New(positions.Config{
		CheckInterval: cfg.PositionCheckInterval, StaleAfter: cfg.PositionStaleAfter, RequestTimeout: cfg.PushRequestTimeout,
		Workers: cfg.PositionWorkers, QueueSize: cfg.PositionQueueSize, BatchSize: cfg.PositionScanBatchSize,
	}, repo, c.push, c.Telemetry, tracer, log)
	if err = c.Telemetry.RegisterPositionGauges(checks.QueueSize, checks.Active); err != nil {
		return fmt.Errorf("register position gauges: %w", err)
	}
	brokerConfig := kafka.Config{
		Brokers: cfg.BrokerBrokers, EventsTopic: cfg.EventsTopic, CommandsTopic: cfg.CommandsTopic, DLQTopic: cfg.DLQTopic, Group: cfg.ConsumerGroup,
		PublishTimeout: cfg.PublishTimeout, CommitTimeout: cfg.CommitTimeout, PollTimeout: cfg.PollTimeout, LagInterval: cfg.LagInterval,
		MaxPartitions: cfg.MaxPartitions, MaxPollRecords: cfg.MaxPollRecords,
		Retry: policies.retry, PublishAttemptTimeout: cfg.BrokerAttemptTimeout,
	}
	messagingTracer := c.Telemetry.TracerProvider.Tracer("trip-service/messaging")
	messagingMeter := c.Telemetry.MeterProvider.Meter("trip-service/messaging")
	c.producer, err = kafka.NewProducer(brokerConfig, log, messagingTracer, messagingMeter)
	if err != nil {
		return fmt.Errorf("initialize event producer: %w", err)
	}
	createUC := createcase.New(repo, tx, c.Telemetry, log)
	getUC := getcase.New(repo)
	outboxStore := outboxrepo.New(c.pool, cfg.QueryTimeout)
	if err = c.Telemetry.RegisterOutboxPending(outboxStore.CountPending); err != nil {
		return fmt.Errorf("register outbox metrics: %w", err)
	}
	// Selection + failed-attempt persistence + commit retain their own query
	// budgets after a broker publication has exhausted its total deadline.
	outboxTx := transaction.New(c.pool, cfg.PublishTimeout+3*cfg.QueryTimeout)
	c.outbox = outboxworker.New(outboxworker.Config{PollInterval: cfg.OutboxPollInterval, PublishTimeout: cfg.PublishTimeout, QueryTimeout: cfg.QueryTimeout, BatchSize: cfg.OutboxBatchSize}, outboxStore, outboxTx, c.producer, policies.retry, c.Telemetry, log)
	finishUC := finishcase.New(repo, tx, c.Telemetry, checks, outboxStore, log)
	saveUC := savecase.New(repo, tx, c.Telemetry, checks, time.Now)
	listUC := listcase.New(repo)
	c.consumer, err = tripcommands.NewConsumer(brokerConfig, createcommand.New(repo, tx, createUC), log, messagingTracer, messagingMeter)
	if err != nil {
		return fmt.Errorf("initialize command consumer: %w", err)
	}
	create := createhandler.New(createUC, log)
	get := gethandler.New(getUC, log)
	finish := finishhandler.New(finishUC, log)
	save := savehandler.New(saveUC, log)
	list := listhandler.New(listUC, log)
	router, err := transport.New(transport.Actions{Create: create.Handle, Get: get.Handle, Finish: finish.Handle, SavePosition: save.Handle, ListPositions: list.Handle}, c.pool.Ping, cfg.QueryTimeout)
	if err != nil {
		return fmt.Errorf("initialize HTTP router: %w", err)
	}
	c.Server = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           c.Telemetry.HTTP(router),
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}
	c.GRPC = grpctransport.New(grpctransport.Actions{Create: createUC, Get: getUC, Finish: finishUC, SavePosition: saveUC, ListPositions: listUC}, log, c.Telemetry.TracerProvider, c.Telemetry.MeterProvider)
	var listenerConfig net.ListenConfig
	c.grpcListener, err = listenerConfig.Listen(startup, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	// The signal context expires before HTTP drains. Close owns scanner shutdown.
	c.checks = checks
	c.checks.Start(context.WithoutCancel(ctx))
	c.outbox.Start(context.WithoutCancel(ctx))
	return nil
}

// Close drains telemetry (including the DB gauge) before closing the DB pool.
// The caller shuts down HTTP first; every phase shares the same total budget.
func (c *Container) Close(ctx context.Context) error {
	var drainErr error
	if c.checks != nil {
		drainErr = c.checks.Shutdown(ctx)
	}
	if c.outbox != nil {
		drainErr = errors.Join(drainErr, c.outbox.Shutdown(ctx))
	}
	if c.push != nil {
		drainErr = errors.Join(drainErr, c.push.Close())
	}
	if c.consumer != nil {
		drainErr = errors.Join(drainErr, c.consumer.Shutdown(ctx))
	}
	if c.producer != nil {
		flush, cancel := context.WithTimeout(ctx, flushBudget(ctx))
		if err := c.producer.Close(flush); err != nil {
			c.Telemetry.Logger.WarnContext(ctx, "broker flush incomplete; dropping pending events", "error", err)
		}
		cancel()
	}
	// An optional collector cannot consume the database's shutdown budget.
	// Reserve at least three quarters of the remaining budget for the pool.
	flush, cancel := context.WithTimeout(ctx, flushBudget(ctx))
	if err := c.Telemetry.Shutdown(flush); err != nil {
		c.Telemetry.Logger.WarnContext(ctx, "telemetry flush incomplete; dropping pending observations", "error", err)
	}
	cancel()
	if c.pool == nil {
		return drainErr
	}
	done := make(chan struct{})
	go func() { c.pool.Close(); close(done) }()
	select {
	case <-done:
		return drainErr
	case <-ctx.Done():
		return errors.Join(drainErr, fmt.Errorf("close database: %w", ctx.Err()))
	}
}

type policies struct {
	retry  *resilience.Retry
	bucket *resilience.Bucket
}

func (c *Container) newPolicies(cfg config.Config) (policies, error) {
	meter := c.Telemetry.MeterProvider.Meter("trip-service/resilience")
	retry, err := resilience.New(resilience.Config{MaxAttempts: cfg.RetryMaxAttempts, Initial: cfg.BackoffInitial, Max: cfg.BackoffMax, Multiplier: cfg.BackoffMultiplier, Jitter: cfg.BackoffJitter}, meter, c.Telemetry.Logger)
	if err != nil {
		return policies{}, err
	}
	bucket, err := resilience.NewBucket(cfg.PushRateRPS, cfg.PushRateBurst, meter, c.Telemetry.Logger)
	if err != nil {
		return policies{}, err
	}
	return policies{retry: retry, bucket: bucket}, nil
}

func flushBudget(ctx context.Context) time.Duration {
	budget := time.Second
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/4)
	}
	return budget
}
