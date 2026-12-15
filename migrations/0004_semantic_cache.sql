-- +goose Up
-- Embedding dimension is fixed at 1536; changing it requires a new migration.
CREATE TABLE IF NOT EXISTS semantic_cache (
    id bigserial PRIMARY KEY,
    namespace text NOT NULL DEFAULT '',
    model text NOT NULL,
    params_hash bytea NOT NULL,
    embedding vector(1536) NOT NULL,
    response jsonb NOT NULL,
    prompt_tokens int NOT NULL DEFAULT 0,
    completion_tokens int NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    hits int NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_semantic_cache_hnsw ON semantic_cache USING hnsw (embedding vector_cosine_ops);
CREATE INDEX IF NOT EXISTS idx_semantic_cache_lookup ON semantic_cache (namespace, model, params_hash);

-- +goose Down
DROP TABLE IF EXISTS semantic_cache;
