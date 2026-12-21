-- +goose Up
CREATE TABLE IF NOT EXISTS batches (
    id text PRIMARY KEY,
    key_id uuid,
    endpoint text NOT NULL,
    status text NOT NULL DEFAULT 'in_progress',
    total_requests int NOT NULL DEFAULT 0,
    completed_requests int NOT NULL DEFAULT 0,
    failed_requests int NOT NULL DEFAULT 0,
    results jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);

CREATE INDEX IF NOT EXISTS idx_batches_key_created ON batches (key_id, created_at DESC);

-- +goose Down
DROP TABLE IF EXISTS batches;
