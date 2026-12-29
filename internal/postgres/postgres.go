// Package postgres provides context-bound transactions and trip persistence.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Ilushka-Ilushka/TripGo/internal/trip"
	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}
type txKey struct{ owner *Store }
type Store struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, timeout time.Duration) *Store {
	return &Store{pool: pool, timeout: timeout}
}
func (s *Store) executor(ctx context.Context) executor {
	if tx, ok := ctx.Value(txKey{s}).(pgx.Tx); ok {
		return tx
	}
	return s.pool
}
func (s *Store) Do(ctx context.Context, fn func(context.Context) error) error {
	if _, ok := ctx.Value(txKey{s}).(pgx.Tx); ok {
		return fn(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	// Rollback uses an independent bounded context even when the request timed out.
	// It also runs during panic unwinding; the original panic is not swallowed.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if err = fn(context.WithValue(ctx, txKey{s}, tx)); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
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
		"price", "status", "started_at", "finished_at",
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
		&t.Price, &t.Status, &t.StartedAt, &t.FinishedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, trip.ErrNotFound
	}
	if err != nil {
		return t, fmt.Errorf("read trip: %w", err)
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
func (s *Store) History(ctx context.Context, id uuid.UUID, from *string, to string, at time.Time) error {
	b := sq.Insert("trip_status_history").
		Columns("trip_id", "from_status", "to_status", "changed_at").
		Values(id, from, to, at).
		PlaceholderFormat(sq.Dollar)
	return s.exec(ctx, b)
}
