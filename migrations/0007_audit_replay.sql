-- +goose Up
ALTER TABLE virtual_keys ADD COLUMN IF NOT EXISTS audit_enabled boolean NOT NULL DEFAULT false;
ALTER TABLE request_logs ADD COLUMN IF NOT EXISTS audit_prompt jsonb;
ALTER TABLE request_logs ADD COLUMN IF NOT EXISTS audit_response jsonb;

-- +goose Down
ALTER TABLE request_logs DROP COLUMN IF EXISTS audit_response;
ALTER TABLE request_logs DROP COLUMN IF EXISTS audit_prompt;
ALTER TABLE virtual_keys DROP COLUMN IF EXISTS audit_enabled;
