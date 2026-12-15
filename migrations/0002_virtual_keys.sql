-- +goose Up
CREATE TABLE IF NOT EXISTS virtual_keys (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL,
    key_prefix text NOT NULL,
    key_hash bytea UNIQUE NOT NULL,
    allowed_models text[],
    rpm_limit int NOT NULL DEFAULT 0,
    tpm_limit int NOT NULL DEFAULT 0,
    budget_micro_usd bigint NOT NULL DEFAULT 0,
    spent_micro_usd bigint NOT NULL DEFAULT 0,
    system_prompt text NOT NULL DEFAULT '',
    cache_namespace text NOT NULL DEFAULT '',
    expires_at timestamptz,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    metadata jsonb
);

CREATE INDEX IF NOT EXISTS idx_virtual_keys_key_hash ON virtual_keys (key_hash);

-- +goose Down
DROP TABLE IF EXISTS virtual_keys;
