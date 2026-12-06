-- +goose Up
CREATE TABLE IF NOT EXISTS disposal_request_view (
    request_id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    version BIGINT NOT NULL CHECK (version > 0),
    product_id BIGINT NOT NULL CHECK (product_id > 0),
    warehouse_id BIGINT NOT NULL CHECK (warehouse_id > 0),
    reason TEXT NOT NULL CHECK (btrim(reason) <> ''),
    occurred_at TIMESTAMPTZ NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE IF EXISTS disposal_request_view; 
