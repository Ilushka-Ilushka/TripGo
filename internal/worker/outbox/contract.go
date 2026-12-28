//go:generate go run go.uber.org/mock/mockgen@v0.5.2 -source=$GOFILE -destination=mocks_test.go -package=${GOPACKAGE}_test

package outbox

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type repository interface {
	Claim(context.Context, int) ([]model.OutboxEvent, error)
	MarkPublished(context.Context, uuid.UUID) error
	Postpone(context.Context, uuid.UUID, string, time.Duration) error
	OldestAge(context.Context) (time.Duration, error)
}
type (
	txManager interface {
		Do(context.Context, func(context.Context) error) error
	}
	publisher interface {
		PublishCompleted(context.Context, model.TripCompletedEvent) error
	}
	backoff interface{ Delay(int) time.Duration }
	metrics interface {
		OutboxAge(context.Context, time.Duration)
		OutboxPublished(context.Context, string)
	}
)
