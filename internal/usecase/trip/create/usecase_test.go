package create_test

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
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/create"
)

func TestCreate(t *testing.T) {
	failure := errors.New("database failure")
	for _, tc := range []struct {
		name                    string
		insert, history, commit error
	}{
		{"success", nil, nil, nil}, {"busy", trip.ErrDriverBusy, nil, nil}, {"insert failure", failure, nil, nil}, {"history failure", nil, failure, nil}, {"commit failure", nil, nil, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			meter := NewMockmetrics(ctrl)
			data := model.TripData{UserID: uuid.New(), DriverID: uuid.New(), Price: 17}
			var inserted model.Trip
			var afterCommit func(context.Context)
			repo.EXPECT().Create(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, v model.Trip) error { inserted = v; return tc.insert })
			if tc.insert == nil {
				repo.EXPECT().History(gomock.Any(), gomock.Any(), nil, trip.StatusActive, gomock.Any()).DoAndReturn(func(_ context.Context, id uuid.UUID, _ *string, _ string, at time.Time) error {
					if id != inserted.ID || at != inserted.StartedAt {
						t.Fatal("history differs from trip")
					}
					return tc.history
				})
				if tc.history == nil {
					tx.EXPECT().AfterCommit(gomock.Any(), gomock.Any()).Do(func(_ context.Context, fn func(context.Context)) { afterCommit = fn })
				}
			}
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				if err := fn(ctx); err != nil {
					return err
				}
				if tc.commit == nil {
					afterCommit(ctx)
				}
				return tc.commit
			})
			want := errors.Join(tc.insert, tc.history, tc.commit)
			if want == nil {
				meter.EXPECT().TripCreated(gomock.Any())
			}
			got, err := create.New(repo, tx, meter, slog.New(slog.NewJSONHandler(io.Discard, nil))).Execute(context.Background(), data)
			if want != nil {
				if err == nil || !errors.Is(err, want) && !errors.Is(err, tc.insert) && !errors.Is(err, tc.history) && !errors.Is(err, tc.commit) {
					t.Fatalf("error %v want %v", err, want)
				}
				if got.ID != uuid.Nil {
					t.Fatal("failed transaction returned trip")
				}
				return
			}
			if err != nil || got.ID == uuid.Nil || got.Data != data || got.Status != trip.StatusActive {
				t.Fatalf("result %#v %v", got, err)
			}
		})
	}
}

func TestInvalidDataNeverStartsTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, err := create.New(NewMocktripRepository(ctrl), NewMocktxManager(ctrl), NewMockmetrics(ctrl), slog.New(slog.NewJSONHandler(io.Discard, nil))).Execute(context.Background(), model.TripData{})
	var invalid *trip.ValidationError
	if !errors.As(err, &invalid) {
		t.Fatalf("error %v", err)
	}
}
