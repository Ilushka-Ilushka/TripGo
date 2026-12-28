package config

import "testing"

func TestResilienceConfiguration(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"PUSH_RETRY_MAX_ATTEMPTS", "0"},
		{"PUSH_BACKOFF_INITIAL", "3s"},
		{"PUSH_BACKOFF_MAX", "0s"},
		{"PUSH_BACKOFF_MULTIPLIER", "0.5"},
		{"PUSH_BACKOFF_MULTIPLIER", "NaN"},
		{"PUSH_BACKOFF_JITTER", "0"},
		{"PUSH_BACKOFF_JITTER", "1.1"},
		{"PUSH_RATE_LIMIT_RPS", "-1"},
		{"PUSH_RATE_LIMIT_RPS", "Inf"},
		{"PUSH_RATE_LIMIT_BURST", "0"},
		{"PUSH_ATTEMPT_TIMEOUT", "2s"},
		{"BROKER_PUBLISH_ATTEMPT_TIMEOUT", "3s"},
		{"OUTBOX_POLL_INTERVAL", "0s"},
		{"OUTBOX_BATCH_SIZE", "-1"},
	} {
		t.Run(tc.name+tc.value, func(t *testing.T) {
			validEnvironment(t)
			t.Setenv(tc.name, tc.value)
			if _, err := Load(); err == nil {
				t.Fatal("expected resilience config error")
			}
		})
	}
}
