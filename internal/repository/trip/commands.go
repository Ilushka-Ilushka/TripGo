package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (s *Store) LockCommand(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// Hash collisions only serialize unrelated commands; identity remains UUID.
	_, err := s.executor(ctx).Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", id.String())
	if err != nil {
		return fmt.Errorf("acquire command lock: %w", err)
	}
	return nil
}

func (s *Store) CommandProcessed(ctx context.Context, id uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var exists bool
	if err := s.executor(ctx).QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id=$1)", id).Scan(&exists); err != nil {
		return false, fmt.Errorf("read inbox: %w", err)
	}
	return exists, nil
}

func (s *Store) SaveCommand(ctx context.Context, id, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.executor(ctx).Exec(ctx, "INSERT INTO processed_commands (command_id,trip_id) VALUES ($1,$2)", id, tripID)
	if err != nil {
		return fmt.Errorf("insert inbox: %w", err)
	}
	return nil
}
