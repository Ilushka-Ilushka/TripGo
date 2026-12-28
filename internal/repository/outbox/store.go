// Package outbox persists trip event envelopes and delivery state.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"

	"github.com/Ilushka-Ilushka/TripGo/internal/infra/postgres/transaction"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Store struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, queryTimeout time.Duration) *Store {
	return &Store{pool: pool, timeout: queryTimeout}
}

// Fail closed if wiring accidentally picks a pool other than the transaction's.
func (s *Store) tx(ctx context.Context) (transaction.Executor, error) {
	db := transaction.ExecutorFrom(ctx, s.pool)
	if db == s.pool {
		return nil, errors.New("outbox operation requires an active transaction")
	}
	return db, nil
}

func (s *Store) Enqueue(ctx context.Context, event model.TripCompletedEvent) error {
	db, err := s.tx(ctx)
	if err != nil {
		return err
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode completion: %w", err)
	}
	headers := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, headers)
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err = db.Exec(ctx, `INSERT INTO outbox_events
        (id,aggregate_type,aggregate_id,event_type,payload,traceparent,tracestate)
        VALUES ($1,'trip',$2,$3,$4,$5,$6)`, event.EventID, event.TripID, event.EventType, body, headers.Get("traceparent"), headers.Get("tracestate"))
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// Only the outer row is locked. The predecessor check intentionally includes
// locked rows and rows whose backoff hasn't expired, blocking their successors.
func (s *Store) Claim(ctx context.Context, limit int) ([]model.OutboxEvent, error) {
	db, err := s.tx(ctx)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	rows, err := db.Query(ctx, `SELECT e.id,e.aggregate_id,e.event_type,e.payload,e.attempts,
          COALESCE(e.traceparent,''),COALESCE(e.tracestate,'')
        FROM outbox_events e
        WHERE e.published_at IS NULL AND e.next_attempt_at <= now()
          AND NOT EXISTS (
            SELECT 1 FROM outbox_events prior
            WHERE prior.aggregate_type=e.aggregate_type AND prior.aggregate_id=e.aggregate_id
              AND prior.published_at IS NULL AND prior.enqueue_order<e.enqueue_order
          )
        ORDER BY e.next_attempt_at,e.created_at,e.enqueue_order
        LIMIT $1 FOR UPDATE OF e SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	events, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return nil, fmt.Errorf("read outbox: %w", err)
	}
	return events, nil
}

func scanEvent(row pgx.CollectableRow) (model.OutboxEvent, error) {
	var entry model.OutboxEvent
	var id, tripID uuid.UUID
	var kind string
	if err := row.Scan(&id, &tripID, &kind, &entry.Event, &entry.Attempts, &entry.TraceParent, &entry.TraceState); err != nil {
		return entry, err
	}
	if entry.Event.EventID != id || entry.Event.TripID != tripID || entry.Event.EventType != kind || kind != "trip.completed" {
		return entry, fmt.Errorf("invalid completion envelope %s", id)
	}
	return entry, nil
}

func (s *Store) MarkPublished(ctx context.Context, id uuid.UUID) error {
	return s.update(ctx, `UPDATE outbox_events SET published_at=clock_timestamp(),last_error=NULL
        WHERE id=$1 AND published_at IS NULL`, id)
}

func (s *Store) Postpone(ctx context.Context, id uuid.UUID, reason string, delay time.Duration) error {
	return s.update(ctx, `UPDATE outbox_events SET attempts=attempts+1,last_error=$2,
        next_attempt_at=clock_timestamp()+$3::interval WHERE id=$1 AND published_at IS NULL`,
		id, reason, pgtype.Interval{Microseconds: delay.Microseconds(), Valid: true})
}

func (s *Store) update(ctx context.Context, sql string, args ...any) error {
	db, err := s.tx(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	tag, err := db.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("update outbox: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return errors.New("pending event no longer exists")
	}
	return nil
}

func (s *Store) CountPending(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var count int64
	err := s.pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL").Scan(&count)
	return count, err
}

func (s *Store) OldestAge(ctx context.Context) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var micros int64
	err := s.pool.QueryRow(ctx, `SELECT COALESCE((extract(epoch FROM now()-min(created_at))*1000000)::bigint,0)
        FROM outbox_events WHERE published_at IS NULL`).Scan(&micros)
	return time.Duration(micros) * time.Microsecond, err
}
