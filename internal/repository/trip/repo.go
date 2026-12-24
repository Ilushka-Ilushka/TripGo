// Package trip persists trips through the transaction-selected PostgreSQL executor.
package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ilushka-Ilushka/TripGo/internal/domain/trip"
	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
)

type executor interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}
type Store struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, timeout time.Duration) *Store {
	return &Store{pool: pool, timeout: timeout}
}

func (s *Store) executor(ctx context.Context) executor {
	return transaction.ExecutorFrom(ctx, s.pool)
}

func (s *Store) exec(ctx context.Context, b sq.Sqlizer) error {
	query, args, err := b.ToSql()
	if err != nil {
		return fmt.Errorf("build SQL: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err = s.executor(ctx).Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("execute SQL: %w", err)
	}
	return nil
}

func (s *Store) Create(ctx context.Context, t trip.Trip) error {
	b := sq.Insert("trips").
		Columns(
			"id", "user_id", "driver_id",
			"start_latitude", "start_longitude", "end_latitude", "end_longitude",
			"price", "status", "started_at", "created_at", "updated_at",
		).
		Values(
			t.ID, t.UserID, t.DriverID,
			t.Start.Latitude, t.Start.Longitude, t.End.Latitude, t.End.Longitude,
			t.Price, t.Status, t.StartedAt, t.StartedAt, t.StartedAt,
		).
		PlaceholderFormat(sq.Dollar)
	err := s.exec(ctx, b)
	var pgerr *pgconn.PgError
	if errors.As(err, &pgerr) && pgerr.Code == "23505" && pgerr.ConstraintName == "trips_one_active_driver_idx" {
		return trip.ErrDriverBusy
	}
	return err
}

func (s *Store) Get(ctx context.Context, id uuid.UUID, lock bool) (trip.Trip, error) {
	b := sq.Select(
		"id", "user_id", "driver_id",
		"start_latitude", "start_longitude", "end_latitude", "end_longitude",
		"price", "status", "started_at", "finished_at", "last_position_at",
	).
		From("trips").
		Where(sq.Eq{"id": id}).
		PlaceholderFormat(sq.Dollar)
	if lock {
		b = b.Suffix("FOR UPDATE")
	}
	query, args, err := b.ToSql()
	if err != nil {
		return trip.Trip{}, fmt.Errorf("build trip query: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var t trip.Trip
	err = s.executor(ctx).QueryRow(ctx, query, args...).Scan(
		&t.ID, &t.UserID, &t.DriverID,
		&t.Start.Latitude, &t.Start.Longitude, &t.End.Latitude, &t.End.Longitude,
		&t.Price, &t.Status, &t.StartedAt, &t.FinishedAt, &t.LastPositionAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, trip.ErrTripNotFound
	}
	if err != nil {
		return t, fmt.Errorf("read trip: %w", err)
	}
	t.StartedAt = t.StartedAt.UTC()
	if t.LastPositionAt != nil {
		at := t.LastPositionAt.UTC()
		t.LastPositionAt = &at
	}
	if t.FinishedAt != nil {
		at := t.FinishedAt.UTC()
		t.FinishedAt = &at
	}
	return t, nil
}

func (s *Store) Complete(ctx context.Context, id uuid.UUID, at time.Time) error {
	b := sq.Update("trips").
		Set("status", "completed").
		Set("finished_at", at).
		Set("updated_at", at).
		Where(sq.Eq{"id": id}).
		PlaceholderFormat(sq.Dollar)
	return s.exec(ctx, b)
}

func (s *Store) CountActive(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var count int64
	if err := s.executor(ctx).QueryRow(ctx, "SELECT count(*) FROM trips WHERE status = $1", trip.StatusActive).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active trips: %w", err)
	}
	return count, nil
}

func (s *Store) History(ctx context.Context, id uuid.UUID, from *string, to string, at time.Time) error {
	b := sq.Insert("trip_status_history").
		Columns("trip_id", "from_status", "to_status", "changed_at").
		Values(id, from, to, at).
		PlaceholderFormat(sq.Dollar)
	return s.exec(ctx, b)
}
