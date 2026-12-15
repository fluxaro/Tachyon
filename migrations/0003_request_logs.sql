-- +goose Up
CREATE TABLE IF NOT EXISTS request_logs (
    id bigserial PRIMARY KEY,
    ts timestamptz NOT NULL DEFAULT now(),
    request_id text NOT NULL,
    key_id uuid,
    model text NOT NULL,
    provider text NOT NULL,
    upstream_model text NOT NULL,
    status int NOT NULL,
    cache text NOT NULL DEFAULT 'none' CHECK (cache IN ('none', 'l1', 'l2')),
    failovers int NOT NULL DEFAULT 0,
    ttft_ms int NOT NULL DEFAULT 0,
    duration_ms int NOT NULL DEFAULT 0,
    prompt_tokens int NOT NULL DEFAULT 0,
    completion_tokens int NOT NULL DEFAULT 0,
    cost_micro_usd bigint NOT NULL DEFAULT 0,
    error text NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_request_logs_ts ON request_logs (ts DESC);
CREATE INDEX IF NOT EXISTS idx_request_logs_key_ts ON request_logs (key_id, ts DESC);

-- +goose Down
DROP TABLE IF EXISTS request_logs;
