-- +goose Up
CREATE TABLE IF NOT EXISTS teams (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text UNIQUE NOT NULL,
    budget_micro_usd bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE virtual_keys ADD COLUMN IF NOT EXISTS team_id uuid REFERENCES teams(id);
CREATE INDEX IF NOT EXISTS idx_virtual_keys_team_id ON virtual_keys (team_id);

-- +goose Down
DROP INDEX IF EXISTS idx_virtual_keys_team_id;
ALTER TABLE virtual_keys DROP COLUMN IF EXISTS team_id;
DROP TABLE IF EXISTS teams;
