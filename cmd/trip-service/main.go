package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ilushka-Ilushka/TripGo/internal/config"
	"github.com/Ilushka-Ilushka/TripGo/internal/httpapi"
	"github.com/Ilushka-Ilushka/TripGo/internal/postgres"
	"github.com/Ilushka-Ilushka/TripGo/internal/trip"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	poolConfig.MaxConns = cfg.MaxConns
	poolConfig.MinConns = cfg.MinConns
	poolConfig.MaxConnLifetime = cfg.MaxConnLifetime
	poolConfig.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	startup, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	pool, err := pgxpool.NewWithConfig(startup, poolConfig)
	if err != nil {
		cancel()
		return fmt.Errorf("open database: %w", err)
	}
	err = pool.Ping(startup)
	cancel()
	if err != nil {
		pool.Close()
		return fmt.Errorf("database startup ping: %w", err)
	}
	poolCloseStarted := false
	defer func() {
		if !poolCloseStarted {
			pool.Close()
		}
	}()
	store := postgres.New(pool, cfg.QueryTimeout)
	handler, err := httpapi.New(trip.New(store, store), pool.Ping, cfg.QueryTimeout, log)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr: cfg.HTTPAddr, Handler: handler,
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}
	exited := make(chan error, 1)
	go func() { exited <- server.ListenAndServe() }()
	log.Info("HTTP server started", "addr", cfg.HTTPAddr)
	select {
	case err := <-exited:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	shutdownErr := server.Shutdown(shutdown)
	if shutdownErr != nil {
		log.Error("shutdown budget exceeded; forcing connections closed")
		_ = server.Close()
	}
	// Pool.Close has no context parameter and may wait for acquired connections.
	// Keep it within the same shutdown budget; main exits on timeout.
	poolCloseStarted = true
	poolClosed := make(chan struct{})
	go func() { pool.Close(); close(poolClosed) }()
	select {
	case <-poolClosed:
	case <-shutdown.Done():
		return fmt.Errorf("close database within shutdown budget: %w", shutdown.Err())
	}
	if shutdownErr != nil {
		return fmt.Errorf("shutdown: %w", shutdownErr)
	}
	if err = <-exited; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("HTTP server: %w", err)
	}
	log.Info("service stopped gracefully")
	return nil
}
