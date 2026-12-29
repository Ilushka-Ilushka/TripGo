package trip

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func (s *Store) InsertPosition(ctx context.Context, p model.Position) (int64, error) {
	query, args, err := sq.Insert("trip_positions").Columns("trip_id", "latitude", "longitude", "recorded_at").
		Values(p.TripID, p.Coordinates.Latitude, p.Coordinates.Longitude, p.RecordedAt).
		Suffix("RETURNING id").PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return 0, fmt.Errorf("build position insert: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var id int64
	if err = s.executor(ctx).QueryRow(ctx, query, args...).Scan(&id); err != nil {
		return 0, fmt.Errorf("insert position: %w", err)
	}
	return id, nil
}

func (s *Store) UpdateLastPosition(ctx context.Context, id uuid.UUID, at time.Time) error {
	return s.exec(ctx, sq.Update("trips").Set("last_position_at", sq.Expr("GREATEST(last_position_at, ?)", at)).
		Set("updated_at", sq.Expr("now()")).Where(sq.Eq{"id": id}).PlaceholderFormat(sq.Dollar))
}

func (s *Store) ListPositions(ctx context.Context, id uuid.UUID) ([]model.Position, error) {
	b := sq.Select("id", "latitude", "longitude", "recorded_at").From("trip_positions").Where(sq.Eq{"trip_id": id}).OrderBy("recorded_at", "id")
	return collect(ctx, s, b, func(row pgx.CollectableRow) (model.Position, error) {
		p := model.Position{TripID: id}
		err := row.Scan(&p.ID, &p.Coordinates.Latitude, &p.Coordinates.Longitude, &p.RecordedAt)
		p.RecordedAt = p.RecordedAt.UTC()
		return p, err
	})
}

// ListStale keeps the partial-index predicate literal, including for generic plans.
// The UUID tie-breaker ensures equal timestamps straddling a page aren't skipped.
func (s *Store) ListStale(ctx context.Context, staleAfter time.Duration, after *model.StaleTrip, limit int) ([]model.StaleTrip, error) {
	const seen = "COALESCE(last_position_at, started_at)"
	age := pgtype.Interval{Microseconds: staleAfter.Microseconds(), Valid: true}
	b := sq.Select("id", "driver_id", seen+" AS last_seen_at").From("trips").
		Where("status = 'active'").Where(seen+" < now() - ?::interval", age)
	if after != nil {
		b = b.Where("("+seen+", id) > (?, ?)", after.LastSeenAt, after.TripID)
	}
	b = b.OrderBy(seen, "id").Suffix("LIMIT ?", limit)
	return collect(ctx, s, b, func(row pgx.CollectableRow) (model.StaleTrip, error) {
		var target model.StaleTrip
		err := row.Scan(&target.TripID, &target.DriverID, &target.LastSeenAt)
		return target, err
	})
}

func collect[T any](ctx context.Context, s *Store, b sq.SelectBuilder, scan pgx.RowToFunc[T]) ([]T, error) {
	query, args, err := b.PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build select: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	rows, err := s.executor(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query rows: %w", err)
	}
	result, err := pgx.CollectRows(rows, scan)
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	return result, nil
}
