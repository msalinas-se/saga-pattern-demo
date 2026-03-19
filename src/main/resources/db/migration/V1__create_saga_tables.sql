-- ─── Saga State ──────────────────────────────────────────────────────────────
-- Tracks the current state and step of every saga instance.
-- The orchestrator reads/writes this table on every step transition.
CREATE TABLE saga_state (
    id              UUID PRIMARY KEY,
    order_id        VARCHAR(64) NOT NULL UNIQUE,
    status          VARCHAR(32) NOT NULL,   -- STARTED, COMPLETED, COMPENSATING, FAILED
    current_step    VARCHAR(64),            -- last executed step name
    product_id      VARCHAR(64),
    quantity        INT,
    amount          NUMERIC(19,2),
    currency        VARCHAR(8),
    customer_email  VARCHAR(255),
    reservation_id  VARCHAR(128),           -- set after stock reserved
    transaction_id  VARCHAR(128),           -- set after payment processed
    failure_reason  TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT now(),
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX idx_saga_state_status ON saga_state(status);

-- ─── Outbox Table ─────────────────────────────────────────────────────────────
-- Core of the Outbox Pattern: events are written to this table in the SAME
-- database transaction as the saga state update. A poller then publishes them
-- to Kafka. This guarantees at-least-once delivery even if Kafka is temporarily
-- unavailable when the saga step runs.
CREATE TABLE outbox_event (
    id              UUID PRIMARY KEY,
    aggregate_id    VARCHAR(64) NOT NULL,   -- saga/order ID
    event_type      VARCHAR(128) NOT NULL,  -- e.g. "StockReserved", "PaymentFailed"
    topic           VARCHAR(128) NOT NULL,  -- Kafka topic to publish to
    payload         JSONB NOT NULL,         -- event body (serialized)
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',  -- PENDING | PUBLISHED
    created_at      TIMESTAMP NOT NULL DEFAULT now(),
    published_at    TIMESTAMP
);

CREATE INDEX idx_outbox_status ON outbox_event(status);
CREATE INDEX idx_outbox_aggregate ON outbox_event(aggregate_id);
