-- +goose Up
ALTER TABLE request_logs
    ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'primary' CHECK (kind IN ('primary', 'shadow')),
    ADD COLUMN IF NOT EXISTS output_chars int NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS primary_provider text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS primary_model text NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE request_logs
    DROP COLUMN IF EXISTS primary_model,
    DROP COLUMN IF EXISTS primary_provider,
    DROP COLUMN IF EXISTS output_chars,
    DROP COLUMN IF EXISTS kind;
