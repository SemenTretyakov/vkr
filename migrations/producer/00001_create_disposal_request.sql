-- +goose Up
-- Adopt the identical table created by the original Compose init script, if present.
CREATE TABLE IF NOT EXISTS disposal_request (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    event_id UUID NOT NULL UNIQUE DEFAULT uuidv7(),
    product_id BIGINT NOT NULL CHECK (product_id > 0),
    warehouse_id BIGINT NOT NULL CHECK (warehouse_id > 0),
    reason TEXT NOT NULL CHECK (btrim(reason) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE IF EXISTS disposal_request;