-- +goose Up
ALTER TABLE idempotency_keys ADD COLUMN request_hash CHAR(64) NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE idempotency_keys DROP COLUMN request_hash;
