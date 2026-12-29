package positions

import (
	"bytes"
	"context"
	"slices"
	"sync"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type task struct {
	trip   model.StaleTrip
	scan   trace.SpanContext
	cancel context.CancelFunc // non-nil once claimed by a worker
}

// Newest first: both extremes are accessible in O(1). Insertion and
// cancellation shift at most QueueSize pointers (100 by default).
func newestFirst(a, b *task) int {
	if order := b.trip.LastSeenAt.Compare(a.trip.LastSeenAt); order != 0 {
		return order
	}
	return bytes.Compare(b.trip.TripID[:], a.trip.TripID[:])
}

type queue struct {
	mu          sync.Mutex
	ready       *sync.Cond
	closed      bool
	pending     []*task
	tracked     map[uuid.UUID]*task // pending and in flight
	invalidated map[uuid.UUID]bool  // only during a scan
	active      int
}

func newQueue(size int) *queue {
	q := &queue{pending: make([]*task, 0, size), tracked: make(map[uuid.UUID]*task)}
	q.ready = sync.NewCond(&q.mu)
	return q
}

func (q *queue) close() {
	q.mu.Lock()
	q.closed = true
	q.ready.Broadcast()
	q.mu.Unlock()
}

// A position can commit while ListStale is reading an older snapshot.
// Remember even cancellations without a tracked task until this scan ends.
func (q *queue) beginScan() func() {
	q.mu.Lock()
	q.invalidated = make(map[uuid.UUID]bool)
	q.mu.Unlock()
	return func() {
		q.mu.Lock()
		q.invalidated = nil
		q.mu.Unlock()
	}
}

func (q *queue) offer(t *task) (result string, dropped *task) {
	q.mu.Lock()
	defer q.mu.Unlock()
	id := t.trip.TripID
	if q.closed || q.invalidated[id] {
		return "", nil
	}
	if q.tracked[id] != nil {
		return "duplicate", nil
	}
	if len(q.pending) == cap(q.pending) {
		if !t.trip.LastSeenAt.Before(q.pending[0].trip.LastSeenAt) {
			return "dropped", t
		}
		dropped = q.pending[0]
		delete(q.tracked, dropped.trip.TripID)
		q.pending = slices.Delete(q.pending, 0, 1)
	}
	i, _ := slices.BinarySearchFunc(q.pending, t, newestFirst)
	q.pending = slices.Insert(q.pending, i, t)
	q.tracked[id] = t
	q.ready.Signal()
	return "queued", dropped
}

func (q *queue) take(ctx context.Context) (context.Context, *task) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.pending) == 0 && !q.closed {
		q.ready.Wait()
	}
	if ctx.Err() != nil {
		// Forced shutdown: do not dispatch the remaining backlog.
		for _, pending := range q.pending {
			delete(q.tracked, pending.trip.TripID)
		}
		clear(q.pending)
		q.pending = q.pending[:0]
		q.closed = true
		return ctx, nil
	}
	if len(q.pending) == 0 {
		return ctx, nil
	}
	last := len(q.pending) - 1
	t := q.pending[last]
	q.pending = slices.Delete(q.pending, last, last+1)
	ctx, t.cancel = context.WithCancel(ctx)
	q.active++
	return ctx, t
}

func (q *queue) finish(t *task) {
	t.cancel()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.active--
	if q.tracked[t.trip.TripID] == t {
		delete(q.tracked, t.trip.TripID)
	}
}

func (p *Pool) Cancel(ctx context.Context, id uuid.UUID) {
	q := p.queue
	q.mu.Lock()
	if q.invalidated != nil {
		q.invalidated[id] = true
	}
	t := q.tracked[id]
	// An in-flight request remains tracked until its cancellation returns.
	if t != nil && t.cancel == nil {
		delete(q.tracked, id)
		i := slices.Index(q.pending, t)
		q.pending = slices.Delete(q.pending, i, i+1)
	}
	q.mu.Unlock()
	if t == nil {
		return
	}
	if t.cancel != nil {
		t.cancel()
		return
	}
	p.metrics.PositionRequest(ctx, "cancelled", 0)
}

func (p *Pool) QueueSize() int {
	p.queue.mu.Lock()
	defer p.queue.mu.Unlock()
	return len(p.queue.pending)
}

func (p *Pool) Active() int {
	p.queue.mu.Lock()
	defer p.queue.mu.Unlock()
	return p.queue.active
}
