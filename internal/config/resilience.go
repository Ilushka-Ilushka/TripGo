package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

func (c *Config) loadResilience() error {
	for name, dst := range map[string]*time.Duration{
		"PUSH_ATTEMPT_TIMEOUT": &c.PushAttemptTimeout, "BROKER_PUBLISH_ATTEMPT_TIMEOUT": &c.BrokerAttemptTimeout,
		"PUSH_BACKOFF_INITIAL": &c.BackoffInitial, "PUSH_BACKOFF_MAX": &c.BackoffMax, "OUTBOX_POLL_INTERVAL": &c.OutboxPollInterval,
	} {
		value, err := time.ParseDuration(os.Getenv(name))
		if err != nil || value <= 0 {
			return fmt.Errorf("%s must be a positive duration", name)
		}
		*dst = value
	}
	for name, dst := range map[string]*int{"PUSH_RETRY_MAX_ATTEMPTS": &c.RetryMaxAttempts, "PUSH_RATE_LIMIT_BURST": &c.PushRateBurst, "OUTBOX_BATCH_SIZE": &c.OutboxBatchSize} {
		value, err := strconv.ParseInt(os.Getenv(name), 10, 32)
		if err != nil || value <= 0 {
			return fmt.Errorf("%s must be a positive integer", name)
		}
		*dst = int(value)
	}
	if err := c.loadRetryFloats(); err != nil {
		return err
	}
	if c.BackoffInitial > c.BackoffMax {
		return errors.New("PUSH_BACKOFF_INITIAL must not exceed PUSH_BACKOFF_MAX")
	}
	if c.PushAttemptTimeout > c.PushRequestTimeout {
		return errors.New("PUSH_ATTEMPT_TIMEOUT must not exceed PUSH_REQUEST_TIMEOUT")
	}
	if c.BrokerAttemptTimeout > c.PublishTimeout {
		return errors.New("BROKER_PUBLISH_ATTEMPT_TIMEOUT must not exceed BROKER_PUBLISH_TIMEOUT")
	}
	return nil
}

func (c *Config) loadRetryFloats() error {
	for name, dst := range map[string]*float64{"PUSH_BACKOFF_MULTIPLIER": &c.BackoffMultiplier, "PUSH_BACKOFF_JITTER": &c.BackoffJitter, "PUSH_RATE_LIMIT_RPS": &c.PushRateRPS} {
		value, err := strconv.ParseFloat(os.Getenv(name), 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return fmt.Errorf("%s must be finite", name)
		}
		*dst = value
	}
	if c.BackoffMultiplier < 1 {
		return errors.New("PUSH_BACKOFF_MULTIPLIER must be at least one")
	}
	if c.BackoffJitter <= 0 || c.BackoffJitter > 1 {
		return errors.New("PUSH_BACKOFF_JITTER must be in (0,1]")
	}
	if c.PushRateRPS <= 0 {
		return errors.New("PUSH_RATE_LIMIT_RPS must be positive")
	}
	return nil
}
