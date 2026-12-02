-- +goose Up
-- Persist the trace context of the transaction that created the event, so the
-- outbox poller can publish the Kafka message as part of the same trace.
ALTER TABLE orders_outbox
    ADD COLUMN trace_parent TEXT NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE orders_outbox
    DROP COLUMN IF EXISTS trace_parent;
