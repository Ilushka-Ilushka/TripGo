// Package container is the sole composition root for concrete service dependencies.
package container

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ilushka-Ilushka/TripGo/internal/config"
	"github.com/Ilushka-Ilushka/TripGo/internal/gateway/push"
	transport "github.com/Ilushka-Ilushka/TripGo/internal/http"
	"github.com/Ilushka-Ilushka/TripGo/internal/http/domainerror"
	listhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/position/list"
	savehandler "github.com/Ilushka-Ilushka/TripGo/internal/http/position/save"
	createhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/create"
	finishhandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/finish"
	gethandler "github.com/Ilushka-Ilushka/TripGo/internal/http/trip/get"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/telemetry"
	repository "github.com/Ilushka-Ilushka/TripGo/internal/repository/trip"
	listcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/list"
	savecase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/save"
	createcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/create"
	finishcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/finish"
	getcase "github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/get"
	"github.com/Ilushka-Ilushka/TripGo/internal/worker/positions"
)

type Container struct {
	Server    *http.Server
	Telemetry *telemetry.Telemetry
	pool      *pgxpool.Pool
	checks    *positions.Pool
	push      *push.Client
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
	tracer := c.Telemetry.TracerProvider.Tracer("trip-service/positions")
	c.push, err = push.New(cfg.PushHTTPURL, cfg.PushRequestTimeout, tracer)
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
	create := createhandler.New(createcase.New(repo, tx, c.Telemetry, log), log)
	get := gethandler.New(getcase.New(repo), log)
	finish := finishhandler.New(finishcase.New(repo, tx, c.Telemetry, checks, log), log)
	save := savehandler.New(savecase.New(repo, tx, c.Telemetry, checks, time.Now), log)
	list := listhandler.New(listcase.New(repo), log)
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
	// The signal context expires before HTTP drains. Close owns scanner shutdown.
	c.checks = checks
	c.checks.Start(context.WithoutCancel(ctx))
	return nil
}

// Close drains telemetry (including the DB gauge) before closing the DB pool.
// The caller shuts down HTTP first; every phase shares the same total budget.
func (c *Container) Close(ctx context.Context) error {
	var drainErr error
	if c.checks != nil {
		drainErr = c.checks.Shutdown(ctx)
	}
	if c.push != nil {
		c.push.CloseIdleConnections()
	}
	// An optional collector cannot consume the database's shutdown budget.
	// Reserve at least three quarters of the remaining budget for the pool.
	flushBudget := time.Second
	if deadline, ok := ctx.Deadline(); ok {
		flushBudget = min(flushBudget, time.Until(deadline)/4)
	}
	flush, cancel := context.WithTimeout(ctx, flushBudget)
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
