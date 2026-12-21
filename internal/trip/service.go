// Package trip contains the lab's trip lifecycle and its storage boundary.
package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

var (
	ErrNotFound   = errors.New("trip not found")
	ErrCompleted  = errors.New("trip completed")
	ErrDriverBusy = errors.New("driver busy")
)

type Coordinates struct{ Latitude, Longitude float64 }
type Data struct {
	UserID, DriverID uuid.UUID
	Start, End       Coordinates
	Price            int64
}
type Trip struct {
	Data
	ID         uuid.UUID
	Status     string
	StartedAt  time.Time
	FinishedAt *time.Time
}
type TxManager interface {
	Do(context.Context, func(context.Context) error) error
}
type Repository interface {
	Create(context.Context, Trip) error
	Get(context.Context, uuid.UUID, bool) (Trip, error)
	Complete(context.Context, uuid.UUID, time.Time) error
	History(context.Context, uuid.UUID, *string, string, time.Time) error
}
type Service struct {
	repo Repository
	tx   TxManager
}

func New(repo Repository, tx TxManager) *Service { return &Service{repo: repo, tx: tx} }
func (s *Service) Create(ctx context.Context, data Data) (Trip, error) {
	t := Trip{Data: data, ID: uuid.New(), Status: "active", StartedAt: time.Now().UTC()}
	err := s.tx.Do(ctx, func(ctx context.Context) error {
		if err := s.repo.Create(ctx, t); err != nil {
			return fmt.Errorf("create trip: %w", err)
		}
		return s.repo.History(ctx, t.ID, nil, t.Status, t.StartedAt)
	})
	return t, err
}
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Trip, error) {
	return s.repo.Get(ctx, id, false)
}
func (s *Service) Finish(ctx context.Context, id uuid.UUID) (Trip, error) {
	var t Trip
	err := s.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		t, err = s.repo.Get(ctx, id, true)
		if err != nil {
			return err
		}
		if t.Status != "active" {
			return ErrCompleted
		}
		now := time.Now().UTC()
		if err = s.repo.Complete(ctx, id, now); err != nil {
			return err
		}
		previous := t.Status
		t.Status = "completed"
		t.FinishedAt = &now
		return s.repo.History(ctx, id, &previous, t.Status, now)
	})
	return t, err
}
