package push_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"

	"github.com/Ilushka-Ilushka/TripGo/internal/gateway/push"
	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestRequestPositionHTTP(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	trip := model.StaleTrip{TripID: uuid.New(), DriverID: uuid.New()}
	propagated := make(chan trace.SpanContext, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/push" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("invalid request: %s %s", r.Method, r.URL.Path)
		}
		ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		propagated <- trace.SpanContextFromContext(ctx)
		var payload struct {
			ID        string            `json:"request_id"`
			Recipient uuid.UUID         `json:"recipient_id"`
			Kind      string            `json:"kind"`
			Data      map[string]string `json:"data"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&payload); err != nil {
			t.Error(err)
		}
		if payload.ID == "" || payload.Recipient != trip.DriverID || payload.Kind != "REQUEST_POSITION" || payload.Data["trip_id"] != trip.TripID.String() {
			t.Error("incorrect push payload")
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"message_id":"one","accepted_at":"2026-08-24T12:00:05Z"}`)
	}))
	defer server.Close()
	client, err := push.New(server.URL+"/", time.Second, provider.Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	if err = client.RequestPosition(t.Context(), trip); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindClient || !spans[0].SpanContext().Equal((<-propagated).WithRemote(false)) {
		t.Fatal("missing propagated client span")
	}
}

func TestStatusErrorNoRetriesOrRedirects(t *testing.T) {
	for _, code := range []int{307, 400, 429, 503} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.Header().Set("Location", "/redirect")
				w.Header().Set("Retry-After", "5")
				w.WriteHeader(code)
			}))
			defer server.Close()
			client, err := push.New(server.URL, time.Second, noop.Tracer{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			err = client.RequestPosition(t.Context(), model.StaleTrip{})
			var status *push.HTTPError
			if !errors.As(err, &status) || status.StatusCode != code || status.RetryAfter != "5" || calls.Load() != 1 {
				t.Fatalf("calls=%d, error=%v", calls.Load(), err)
			}
		})
	}
}

func TestTransportTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer server.Close()
	client, err := push.New(server.URL, 50*time.Millisecond, noop.Tracer{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	err = client.RequestPosition(t.Context(), model.StaleTrip{})
	var transport *url.Error
	if !errors.As(err, &transport) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, endpoint := range []string{"", "://bad", "https://", "ftp://example.org", "http://user@example.org", "http://example.org?token=redacted"} {
		if _, err := push.New(endpoint, time.Second, noop.Tracer{}); err == nil {
			t.Errorf("accepted %s", endpoint)
		}
	}
	if _, err := push.New("http://example.org", 0, noop.Tracer{}); err == nil {
		t.Error("accepted zero timeout")
	}
}
