package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Ilushka-Ilushka/TripGo/internal/config"
	"github.com/Ilushka-Ilushka/TripGo/internal/container"
)

func main() {
	if err := run(); err != nil {
		// Startup can fail before the injected application logger exists.
		slog.New(slog.NewJSONHandler(os.Stdout, nil)).Error("service stopped", "service", "trip-service", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	app, err := container.New(ctx, cfg)
	if err != nil {
		return err
	}
	log := app.Telemetry.Logger
	exited := app.Start(ctx)
	log.InfoContext(ctx, "service started", "http_addr", cfg.HTTPAddr, "grpc_addr", cfg.GRPCAddr)
	var serveErr error
	select {
	case serveErr = <-exited:
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	shutdownErr := app.Shutdown(shutdown)
	if shutdownErr != nil {
		log.ErrorContext(shutdown, "shutdown budget exceeded; forcing connections closed")
	}
	closeErr := app.Close(shutdown)
	if err = errors.Join(serveErr, shutdownErr, closeErr); err != nil {
		return fmt.Errorf("stop service: %w", err)
	}
	log.InfoContext(shutdown, "service stopped gracefully")
	return nil
}
