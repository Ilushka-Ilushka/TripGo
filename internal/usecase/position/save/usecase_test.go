package save_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/position/save"
)

func TestSave(t *testing.T) {
	failure := errors.New("write failed")
	for _, tc := range []struct {
		name                                string
		fetch, insert, update, commit, want error
	}{
		{name: "success"},
		{name: "validation", want: &trip.ValidationError{}},
		{name: "missing", fetch: trip.ErrTripNotFound, want: trip.ErrTripNotFound},
		{name: "completed", want: trip.ErrTripCompleted},
		{name: "insert", insert: failure, want: failure},
		{name: "update", update: failure, want: failure},
		{name: "commit", commit: failure, want: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx, queue, meter := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockchecks(ctrl), NewMockmetrics(ctrl)
			now := time.Unix(1_800_000_000, 0).UTC()
			uc := save.New(repo, tx, meter, queue, func() time.Time { return now })
			p := model.Position{TripID: uuid.New(), RecordedAt: now}
			if tc.name == "validation" {
				p.RecordedAt = now.Add(time.Hour)
				var invalid *trip.ValidationError
				if _, err := uc.Execute(t.Context(), p); !errors.As(err, &invalid) {
					t.Fatalf("got %v", err)
				}
				return
			}
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				if err := fn(ctx); err != nil {
					return err
				}
				return tc.commit
			})
			status := trip.StatusActive
			if tc.name == "completed" {
				status = trip.StatusCompleted
			}
			repo.EXPECT().Get(gomock.Any(), p.TripID, true).Return(model.Trip{Status: status}, tc.fetch)
			if tc.fetch == nil && status == trip.StatusActive {
				repo.EXPECT().InsertPosition(gomock.Any(), p).Return(int64(42), tc.insert)
				if tc.insert == nil {
					repo.EXPECT().UpdateLastPosition(gomock.Any(), p.TripID, now).Return(tc.update)
				}
			}
			if tc.want == nil {
				queue.EXPECT().Cancel(gomock.Any(), p.TripID)
				meter.EXPECT().PositionSaved(gomock.Any())
			}
			got, err := uc.Execute(t.Context(), p)
			if !errors.Is(err, tc.want) || (err == nil && got.ID != 42) || (err != nil && got.ID != 0) {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}
