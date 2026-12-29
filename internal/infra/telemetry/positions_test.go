package telemetry

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestPositionMetrics(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	f.PositionSaved(ctx)
	f.RowsRead(ctx, 250)
	f.RowsRead(ctx, 0)
	for _, result := range []string{"queued", "queued", "duplicate", "dropped"} {
		f.StaleCheck(ctx, result)
	}
	f.PositionRequest(ctx, "success", 250*time.Millisecond)
	f.PositionRequest(ctx, "error", time.Second)
	f.PositionRequest(ctx, "cancelled", 0)
	data := f.collect(t)
	assertCounter(t, data["tripgo.positions.saved"], map[string]int64{"": 1})
	assertCounter(t, data["tripgo.stale_checks"], map[string]int64{"queued": 2, "duplicate": 1, "dropped": 1})
	assertCounter(t, data["tripgo.position_requests"], map[string]int64{"success": 1, "error": 1, "cancelled": 1})
	rows := data["tripgo.stale_checks.rows_read"].Data.(metricdata.Histogram[int64]).DataPoints
	if len(rows) != 1 || rows[0].Count != 2 || rows[0].Sum != 250 {
		t.Fatal(rows)
	}
	duration := data["tripgo.position_requests.duration"]
	pts := duration.Data.(metricdata.Histogram[float64]).DataPoints
	if duration.Unit != "s" || len(pts) != 2 {
		t.Fatal(duration)
	}
	got := make(map[string]float64)
	for _, pt := range pts {
		label, _ := pt.Attributes.Value("result")
		if pt.Count != 1 || pt.Attributes.Len() != 1 {
			t.Fatal(pt)
		}
		got[label.AsString()] = pt.Sum
	}
	if !maps.Equal(got, map[string]float64{"success": .25, "error": 1}) {
		t.Fatal(got)
	}
}

func assertCounter(t *testing.T, m metricdata.Metrics, want map[string]int64) {
	t.Helper()
	sum := m.Data.(metricdata.Sum[int64])
	if !sum.IsMonotonic || len(sum.DataPoints) != len(want) {
		t.Fatal(m)
	}
	got := make(map[string]int64)
	for _, pt := range sum.DataPoints {
		label, ok := pt.Attributes.Value("result")
		if pt.Attributes.Len() > 1 || !ok && pt.Attributes.Len() != 0 {
			t.Fatal(pt)
		}
		got[label.AsString()] = pt.Value
	}
	if !maps.Equal(got, want) {
		t.Fatalf("%s: %v, want %v", m.Name, got, want)
	}
}

func TestPositionGaugesObserveCurrentState(t *testing.T) {
	f := setup(t)
	var depth, busy int
	if err := f.RegisterPositionGauges(func() int { return depth }, func() int { return busy }); err != nil {
		t.Fatal(err)
	}
	for _, snapshot := range [][2]int{{10, 4}, {0, 1}, {0, 0}} {
		depth, busy = snapshot[0], snapshot[1]
		data := f.collect(t)
		for name, want := range map[string]int{"tripgo.position_requests.queue.size": depth, "tripgo.position_requests.workers.active": busy} {
			pts := data[name].Data.(metricdata.Gauge[int64]).DataPoints
			if len(pts) != 1 || pts[0].Value != int64(want) {
				t.Fatalf("%s: %v, want %d", name, pts, want)
			}
		}
	}
}

func TestPositionsTrace(t *testing.T) {
	f := setup(t)
	router := chi.NewRouter()
	const route = "/api/v1/trips/{tripId}/positions"
	router.Get(route, func(_ http.ResponseWriter, r *http.Request) {
		ctx := f.DBTracer.TraceQueryStart(r.Context(), nil, pgx.TraceQueryStartData{SQL: "SELECT id FROM trip_positions WHERE trip_id = $1"})
		f.DBTracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	})
	f.HTTP(router).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/trips/123/positions", nil))
	spans := f.spans.Ended()
	if len(spans) != 2 || spans[0].Name() != "SELECT trip_positions" || spans[1].Name() != "GET "+route || spans[0].Parent().SpanID() != spans[1].SpanContext().SpanID() {
		t.Fatal(spans)
	}
}
