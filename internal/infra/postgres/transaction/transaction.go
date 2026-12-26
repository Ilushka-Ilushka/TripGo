// Package transaction provides bounded, context-bound PostgreSQL transactions.
package transaction

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Executor interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type (
	key   *pgxpool.Pool
	state struct {
		tx          pgx.Tx
		afterCommit []func(context.Context)
	}
	Manager struct {
		pool    *pgxpool.Pool
		timeout time.Duration
	}
)

func New(pool *pgxpool.Pool, timeout time.Duration) *Manager {
	return &Manager{pool: pool, timeout: timeout}
}

func ExecutorFrom(ctx context.Context, pool *pgxpool.Pool) Executor {
	if current, ok := ctx.Value(key(pool)).(*state); ok {
		return current.tx
	}
	return pool
}

func (m *Manager) Do(ctx context.Context, fn func(context.Context) error) (result error) {
	if _, ok := ctx.Value(key(m.pool)).(*state); ok {
		return fn(ctx)
	}
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	tx, err := m.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), m.timeout)
		defer stop()
		if err := tx.Rollback(cleanup); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			result = errors.Join(result, fmt.Errorf("rollback transaction: %w", err))
		}
	}()
	current := &state{tx: tx}
	if err = fn(context.WithValue(ctx, key(m.pool), current)); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	for _, notify := range current.afterCommit {
		notify(parent)
	}
	return nil
}

// AfterCommit defers non-I/O notifications to the outermost successful commit.
// A transaction context is single-owner, just like the pgx transaction itself.
func (m *Manager) AfterCommit(ctx context.Context, notify func(context.Context)) {
	if current, ok := ctx.Value(key(m.pool)).(*state); ok {
		current.afterCommit = append(current.afterCommit, notify)
		return
	}
	notify(ctx)
}
