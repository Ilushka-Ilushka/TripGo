// Package createcommand applies an inbox command and its trip atomically.
package createcommand

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Usecase struct {
	repo    repository
	tx      txManager
	creator creator
}

func New(repo repository, tx txManager, create creator) *Usecase {
	return &Usecase{repo: repo, tx: tx, creator: create}
}

// Execute returns true for an already committed command, not a driver conflict.
func (u *Usecase) Execute(ctx context.Context, cmd model.CreateTripCommand) (bool, error) {
	if cmd.CommandID == uuid.Nil {
		return false, &trip.ValidationError{Field: "command_id", Reason: "must not be empty"}
	}
	if cmd.IssuedAt.IsZero() {
		return false, &trip.ValidationError{Field: "issued_at", Reason: "must not be empty"}
	}
	if err := cmd.Data.Validate(); err != nil {
		return false, fmt.Errorf("validate command: %w", err)
	}
	var duplicate bool
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		// The FK requires the trip before its inbox row. Serialize contenders
		// before checking the inbox, rather than trying to reserve a broken FK.
		if err := u.repo.LockCommand(ctx, cmd.CommandID); err != nil {
			return fmt.Errorf("lock command: %w", err)
		}
		var err error
		duplicate, err = u.repo.CommandProcessed(ctx, cmd.CommandID)
		if err != nil {
			return fmt.Errorf("find processed command: %w", err)
		}
		if duplicate {
			return nil
		}
		t, err := u.creator.Execute(ctx, cmd.Data)
		if err != nil {
			return fmt.Errorf("create commanded trip: %w", err)
		}
		if err = u.repo.SaveCommand(ctx, cmd.CommandID, t.ID); err != nil {
			return fmt.Errorf("save processed command: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("apply create command transaction: %w", err)
	}
	return duplicate, nil
}
