package resilience

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// HTTPStatus is also used for the HTTP-style retry-after metadata that a
// gRPC service can attach to ResourceExhausted.
func HTTPStatus(code int, retryAfter string, now time.Time) Decision {
	decision := Decision{Retry: code == http.StatusTooManyRequests || (code >= 500 && code <= 599)}
	if !decision.Retry {
		return decision
	}
	raw := strings.TrimSpace(retryAfter)
	if seconds, err := strconv.ParseUint(raw, 10, 64); err == nil {
		decision.HasRetryAfter = true
		decision.RetryAfter = math.MaxInt64
		if seconds <= math.MaxInt64/uint64(time.Second) {
			decision.RetryAfter = time.Duration(seconds) * time.Second
		}
	} else if date, err := http.ParseTime(raw); err == nil {
		decision.HasRetryAfter = true
		decision.RetryAfter = max(0, date.Sub(now))
	}
	return decision
}
