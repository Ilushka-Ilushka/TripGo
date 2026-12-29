package container

import (
	"context"
	"testing"
	"time"

	"github.com/Ilushka-Ilushka/TripGo/internal/infra/telemetry"
)

func TestOfflineCollectorDoesNotFailShutdownOrConsumeBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	observations, err := telemetry.New(ctx, telemetry.Config{Endpoint: "http://127.0.0.1:1", Protocol: "http/protobuf", Sampler: "always_on", LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	observations.TripCreated(ctx)
	_, span := observations.TracerProvider.Tracer("test").Start(ctx, "offline")
	span.End()
	start := time.Now()
	if err = (&Container{Telemetry: observations}).Close(ctx); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed >= 3*time.Second {
		t.Fatalf("telemetry exhausted shutdown budget: %s", elapsed)
	}
	if ctx.Err() != nil {
		t.Fatal("database shutdown budget consumed")
	}
}
