package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/worker/outbox"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func logger() *slog.Logger { return slog.New(slog.NewJSONHandler(io.Discard, nil)) }

func TestDeliveryBudgetAndCommit(t *testing.T) {
	failure := errors.New("commit failed")
	for _, tc := range []struct {
		name            string
		publish, commit error
		result          string
	}{
		{"success", nil, nil, "ok"},
		{"deadline", context.DeadlineExceeded, nil, "error"},
		{"uncertain commit", nil, failure, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx, pub, retry, meter := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl), NewMockbackoff(ctrl), NewMockmetrics(ctrl)
			cfg := outbox.Config{BatchSize: 25, QueryTimeout: time.Second, PublishTimeout: time.Minute}
			worker := outbox.New(cfg, repo, tx, pub, retry, meter, logger())
			entry := model.OutboxEvent{Event: model.TripCompletedEvent{EventID: uuid.New()}, Attempts: 2}
			repo.EXPECT().OldestAge(gomock.Any()).Return(time.Minute, nil)
			meter.EXPECT().OutboxAge(gomock.Any(), time.Minute)
			end := time.Now().Add(10 * time.Second)
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				ctx, cancel := context.WithDeadline(ctx, end)
				defer cancel()
				if err := fn(ctx); err != nil {
					return err
				}
				return tc.commit
			})
			repo.EXPECT().Claim(gomock.Any(), 25).Return([]model.OutboxEvent{entry}, nil)
			pub.EXPECT().PublishCompleted(gomock.Any(), entry.Event).DoAndReturn(func(ctx context.Context, _ model.TripCompletedEvent) error {
				limit, ok := ctx.Deadline()
				if !ok || end.Sub(limit) < time.Second {
					t.Errorf("no budget left to persist: %v", limit)
				}
				return tc.publish
			})
			if tc.publish != nil {
				retry.EXPECT().Delay(2).Return(time.Second)
				repo.EXPECT().Postpone(gomock.Any(), entry.Event.EventID, "broker acknowledgement timeout", time.Second)
			} else {
				repo.EXPECT().MarkPublished(gomock.Any(), entry.Event.EventID)
			}
			if tc.result != "" {
				meter.EXPECT().OutboxPublished(gomock.Any(), tc.result)
			}
			if err := worker.Poll(t.Context()); !errors.Is(err, tc.commit) {
				t.Fatalf("unexpected result %v", err)
			}
		})
	}
}

func TestShutdownInterruptsPublication(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, tx, pub, meter := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl), NewMockmetrics(ctrl)
	cfg := outbox.Config{BatchSize: 1, QueryTimeout: time.Second, PublishTimeout: time.Minute, PollInterval: time.Nanosecond}
	worker := outbox.New(cfg, repo, tx, pub, nil, meter, logger())
	repo.EXPECT().OldestAge(gomock.Any()).Return(time.Second, nil)
	meter.EXPECT().OutboxAge(gomock.Any(), time.Second)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })
	repo.EXPECT().Claim(gomock.Any(), 1).Return([]model.OutboxEvent{{}}, nil)
	started := make(chan struct{})
	pub.EXPECT().PublishCompleted(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ model.TripCompletedEvent) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	worker.Start(t.Context())
	guard, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-started:
	case <-guard.Done():
		t.Fatal("publisher never started")
	}
	if err := worker.Shutdown(guard); err != nil {
		t.Fatal(err)
	}
	if err := worker.Shutdown(guard); err != nil {
		t.Fatal(err)
	}
}
