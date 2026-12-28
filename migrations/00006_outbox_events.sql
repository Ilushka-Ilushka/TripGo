-- +goose Up
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY,
    aggregate_type  TEXT NOT NULL,
    aggregate_id    UUID NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    -- now() is constant within a transaction; UUIDs do not encode enqueue order.
    enqueue_order   BIGINT GENERATED ALWAYS AS IDENTITY,
    -- Transport metadata must not change the event contract.
    traceparent     TEXT,
    tracestate      TEXT
);

CREATE INDEX outbox_events_pending_idx ON outbox_events (next_attempt_at, created_at)
    WHERE published_at IS NULL;
CREATE INDEX outbox_events_predecessor_idx ON outbox_events (aggregate_type, aggregate_id, enqueue_order)
    WHERE published_at IS NULL;

-- +goose Down
DROP TABLE outbox_events;
