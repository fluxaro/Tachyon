-- +goose Up
CREATE TABLE IF NOT EXISTS prompt_templates (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL,
    version int NOT NULL,
    system_prompt text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (name, version)
);

CREATE INDEX IF NOT EXISTS idx_prompt_templates_name_version ON prompt_templates (name, version DESC);

-- +goose Down
DROP TABLE IF EXISTS prompt_templates;
