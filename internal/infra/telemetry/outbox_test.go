package telemetry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestOutboxMetrics(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	f.OutboxPublished(ctx, "ok")
	f.OutboxPublished(ctx, "ok")
	f.OutboxPublished(ctx, "error")
	f.OutboxAge(ctx, 1250*time.Millisecond)
	f.OutboxAge(ctx, 2*time.Minute)
	data := f.collect(t)
	assertCounter(t, data["tripgo.outbox.published"], map[string]int64{"ok": 2, "error": 1})
	age := data["tripgo.outbox.age"]
	pts := age.Data.(metricdata.Histogram[float64]).DataPoints
	if age.Unit != "s" || len(pts) != 1 || pts[0].Attributes.Len() != 0 || pts[0].Count != 2 || pts[0].Sum != 121.25 {
		t.Fatal(age)
	}
}

func TestOutboxPending(t *testing.T) {
	f := setup(t)
	var count int64
	var failure error
	err := f.RegisterOutboxPending(func(context.Context) (int64, error) { return count, failure })
	if err != nil {
		t.Fatal(err)
	}
	const name = "tripgo.outbox.pending"
	for _, n := range []int64{12, 0} {
		count = n
		pts := f.collect(t)[name].Data.(metricdata.Gauge[int64]).DataPoints
		if len(pts) != 1 || pts[0].Value != n || pts[0].Attributes.Len() != 0 {
			t.Fatal(pts)
		}
	}
	failure = errors.New("database unavailable")
	f.OutboxPublished(t.Context(), "error")
	data := f.collect(t)
	if _, ok := data[name]; ok {
		t.Fatal("database failure reported as a pending count")
	}
	assertCounter(t, data["tripgo.outbox.published"], map[string]int64{"error": 1})
}

func TestOutboxGaugeFinalCollection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tel, err := New(ctx, Config{Protocol: "http/protobuf", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	var called atomic.Bool
	err = tel.RegisterOutboxPending(func(ctx context.Context) (int64, error) {
		deadline, bounded := ctx.Deadline()
		if !bounded || time.Until(deadline) > time.Second || ctx.Err() != nil {
			t.Error("pending gauge must receive a live, bounded context")
		}
		called.Store(true)
		return 3, nil
	})
	if err != nil {
		t.Error(err)
	}
	if err := tel.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if !called.Load() {
		t.Fatal("final collection missed pending events")
	}
}

func TestOutboxCollection(t *testing.T) {
	for _, sql := range []string{"INSERT INTO outbox_events(id) VALUES ($1)", "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL", "UPDATE outbox_events SET published_at = now() WHERE id = $1"} {
		if q := describeQuery(sql); q.collection != "outbox_events" {
			t.Fatal(q)
		}
	}
}
