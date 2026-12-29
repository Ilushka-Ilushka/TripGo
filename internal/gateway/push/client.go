package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

type Client struct {
	endpoint string
	http     *http.Client
	tracer   trace.Tracer
}

type HTTPError struct {
	StatusCode int
	RetryAfter string
}

func (e *HTTPError) Error() string { return fmt.Sprintf("push service returned HTTP %d", e.StatusCode) }

func New(baseURL string, timeout time.Duration, tracer trace.Tracer) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid push service URL")
	}
	if timeout <= 0 {
		return nil, errors.New("push request timeout must be positive")
	}
	return &Client{
		endpoint: u.JoinPath("api/v1/push").String(), tracer: tracer,
		http: &http.Client{
			Timeout:       timeout,
			Transport:     http.DefaultTransport.(*http.Transport).Clone(),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func (c *Client) CloseIdleConnections() { c.http.CloseIdleConnections() }

type request struct {
	ID        string            `json:"request_id"`
	Recipient uuid.UUID         `json:"recipient_id"`
	Kind      string            `json:"kind"`
	Data      map[string]string `json:"data"`
}

func (c *Client) RequestPosition(ctx context.Context, trip model.StaleTrip) (err error) {
	ctx, span := c.tracer.Start(ctx, "POST /api/v1/push", trace.WithSpanKind(trace.SpanKindClient))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "request position")
		}
		span.End()
	}()
	body, err := json.Marshal(request{
		ID: uuid.NewString(), Recipient: trip.DriverID, Kind: "REQUEST_POSITION",
		Data: map[string]string{"trip_id": trip.TripID.String()},
	})
	if err != nil {
		return fmt.Errorf("encode push: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build push request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("send push: %w", err)
	}
	defer resp.Body.Close()
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	// Drain small responses for connection reuse without reading arbitrary error pages.
	_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusAccepted {
		return &HTTPError{StatusCode: resp.StatusCode, RetryAfter: resp.Header.Get("Retry-After")}
	}
	if err != nil {
		return fmt.Errorf("read push response: %w", err)
	}
	return nil
}
