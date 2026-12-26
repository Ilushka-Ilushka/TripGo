package createcommand_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
	"github.com/Ilushka-Ilushka/TripGo/internal/usecase/trip/createcommand"
)

func validCommand() model.CreateTripCommand {
	return model.CreateTripCommand{CommandID: uuid.New(), IssuedAt: time.Now(), Data: model.TripData{UserID: uuid.New(), DriverID: uuid.New()}}
}

func TestApplyCommand(t *testing.T) {
	failure := errors.New("database failure")
	for _, tc := range []struct {
		name                               string
		duplicate                          bool
		lock, lookup, create, save, commit error
	}{
		{"created", false, nil, nil, nil, nil, nil},
		{"duplicate", true, nil, nil, nil, nil, nil},
		{"lock failure", false, failure, nil, nil, nil, nil},
		{"lookup failure", false, nil, failure, nil, nil, nil},
		{"busy", false, nil, nil, trip.ErrDriverBusy, nil, nil},
		{"save failure", false, nil, nil, nil, failure, nil},
		{"commit failure", false, nil, nil, nil, nil, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMockrepository(ctrl)
			tx := NewMocktxManager(ctrl)
			creator := NewMockcreator(ctrl)
			cmd := validCommand()
			tripID := uuid.New()
			repo.EXPECT().LockCommand(gomock.Any(), cmd.CommandID).Return(tc.lock)
			if tc.lock == nil {
				repo.EXPECT().CommandProcessed(gomock.Any(), cmd.CommandID).Return(tc.duplicate, tc.lookup)
				if tc.lookup == nil && !tc.duplicate {
					creator.EXPECT().Execute(gomock.Any(), cmd.Data).Return(model.Trip{ID: tripID}, tc.create)
					if tc.create == nil {
						repo.EXPECT().SaveCommand(gomock.Any(), cmd.CommandID, tripID).Return(tc.save)
					}
				}
			}
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				if err := fn(ctx); err != nil {
					return err
				}
				return tc.commit
			})
			duplicate, err := createcommand.New(repo, tx, creator).Execute(context.Background(), cmd)
			var want error
			for _, candidate := range []error{tc.lock, tc.lookup, tc.create, tc.save, tc.commit} {
				if candidate != nil {
					want = candidate
					break
				}
			}
			if !errors.Is(err, want) || duplicate != (tc.duplicate && want == nil) {
				t.Fatalf("duplicate=%v error=%v want=%v", duplicate, err, want)
			}
		})
	}
}

func TestInvalidCommand(t *testing.T) {
	for _, change := range []func(*model.CreateTripCommand){func(c *model.CreateTripCommand) { c.CommandID = uuid.Nil }, func(c *model.CreateTripCommand) { c.IssuedAt = time.Time{} }, func(c *model.CreateTripCommand) { c.Data.DriverID = uuid.Nil }} {
		ctrl := gomock.NewController(t)
		cmd := validCommand()
		change(&cmd)
		_, err := createcommand.New(NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockcreator(ctrl)).Execute(context.Background(), cmd)
		var invalid *trip.ValidationError
		if !errors.As(err, &invalid) {
			t.Fatalf("expected validation, got %v", err)
		}
	}
}
