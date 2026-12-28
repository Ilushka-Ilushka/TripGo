package finish_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/finish"
)

func TestFinish(t *testing.T) {
	failure := errors.New("database failure")
	for _, tc := range []struct {
		name, status                       string
		fetch, save, history, commit, want error
	}{
		{"success", trip.StatusActive, nil, nil, nil, nil, nil},
		{"not found", trip.StatusActive, trip.ErrTripNotFound, nil, nil, nil, trip.ErrTripNotFound},
		{"completed", trip.StatusCompleted, nil, nil, nil, nil, trip.ErrTripCompleted},
		{"read failure", trip.StatusActive, failure, nil, nil, nil, failure},
		{"save failure", trip.StatusActive, nil, failure, nil, nil, failure},
		{"history failure", trip.StatusActive, nil, nil, failure, nil, failure},
		{"enqueue failure", trip.StatusActive, nil, nil, nil, nil, failure},
		{"commit failure", trip.StatusActive, nil, nil, nil, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			meter := NewMockmetrics(ctrl)
			queue := NewMockchecks(ctrl)
			events := NewMockoutbox(ctrl)
			id := uuid.New()
			repo.EXPECT().Get(gomock.Any(), id, true).Return(model.Trip{ID: id, Status: tc.status}, tc.fetch)
			if tc.fetch == nil && tc.status == trip.StatusActive {
				var completed time.Time
				repo.EXPECT().Complete(gomock.Any(), id, gomock.Any()).DoAndReturn(func(_ context.Context, _ uuid.UUID, at time.Time) error { completed = at; return tc.save })
				if tc.save == nil {
					repo.EXPECT().History(gomock.Any(), id, gomock.Any(), trip.StatusCompleted, gomock.Any()).DoAndReturn(func(_ context.Context, _ uuid.UUID, previous *string, _ string, at time.Time) error {
						if previous == nil || *previous != trip.StatusActive || at != completed {
							t.Fatal("invalid history transition")
						}
						return tc.history
					})
				}
			}
			var notify func(context.Context)
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				if err := fn(ctx); err != nil {
					return err
				}
				if tc.commit == nil && notify != nil {
					notify(ctx)
				}
				return tc.commit
			})
			if tc.want == nil {
				queue.EXPECT().Cancel(gomock.Any(), id)
				meter.EXPECT().TripCompleted(gomock.Any())
			}
			if tc.status == trip.StatusActive && tc.fetch == nil && tc.save == nil && tc.history == nil {
				if tc.name != "enqueue failure" {
					tx.EXPECT().AfterCommit(gomock.Any(), gomock.Any()).Do(func(_ context.Context, fn func(context.Context)) { notify = fn })
				}
				events.EXPECT().Enqueue(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, event model.TripCompletedEvent) error {
					if event.TripID != id || event.EventID == uuid.Nil || event.EventType != "trip.completed" || event.FinishedAt.IsZero() || event.OccurredAt.IsZero() {
						t.Fatalf("invalid event %#v", event)
					}
					if tc.name == "enqueue failure" {
						return failure
					}
					return nil
				})
			}
			got, err := finish.New(repo, tx, meter, queue, events, slog.New(slog.NewJSONHandler(io.Discard, nil))).Execute(context.Background(), id)
			if tc.want != nil {
				if !errors.Is(err, tc.want) || got.ID != uuid.Nil {
					t.Fatalf("result %#v %v", got, err)
				}
				return
			}
			if err != nil || got.ID != id || got.Status != trip.StatusCompleted || got.FinishedAt == nil {
				t.Fatalf("result %#v %v", got, err)
			}
		})
	}
}
