package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgvector/pgvector-go"
)

// SemanticCacheEntry represents a row to insert into semantic_cache.
type SemanticCacheEntry struct {
	Namespace        string
	Model            string
	ParamsHash       []byte
	Embedding        []float32
	Response         json.RawMessage
	PromptTokens     int
	CompletionTokens int
	ExpiresAt        time.Time
}

// SemanticHit represents a nearest-neighbor match from semantic_cache.
type SemanticHit struct {
	ID               int64
	Response         json.RawMessage
	PromptTokens     int
	CompletionTokens int
	Similarity       float64
}

// LookupSemantic finds the closest non-expired semantic_cache entry matching
// (namespace, model, paramsHash) using cosine distance with hnsw.ef_search set
// locally in a transaction. Returns ErrNotFound when no row matches.
func (s *PGStore) LookupSemantic(
	ctx context.Context,
	namespace string,
	model string,
	paramsHash []byte,
	embedding []float32,
	efSearch int,
) (*SemanticHit, error) {
	if efSearch <= 0 {
		efSearch = 64
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: begin semantic lookup tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// efSearch is a validated positive integer; SET LOCAL does not accept bind parameters.
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL hnsw.ef_search = %d", efSearch)); err != nil {
		return nil, fmt.Errorf("store: set hnsw.ef_search: %w", err)
	}

	vec := pgvector.NewVector(embedding)
	var hit SemanticHit
	err = tx.QueryRow(ctx, `
		SELECT id, response, prompt_tokens, completion_tokens, 1 - (embedding <=> $4) AS similarity
		FROM semantic_cache
		WHERE namespace = $1 AND model = $2 AND params_hash = $3 AND expires_at > now()
		ORDER BY embedding <=> $4
		LIMIT 1
	`, namespace, model, paramsHash, vec).Scan(
		&hit.ID,
		&hit.Response,
		&hit.PromptTokens,
		&hit.CompletionTokens,
		&hit.Similarity,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: lookup semantic_cache: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: commit semantic lookup tx: %w", err)
	}
	return &hit, nil
}

// InsertSemantic inserts a semantic_cache row unless an unexpired row with the
// same (namespace, model, params_hash) already has similarity >= dedupThreshold.
// It returns true if a new row was inserted, or false if deduplicated.
func (s *PGStore) InsertSemantic(
	ctx context.Context,
	entry *SemanticCacheEntry,
	dedupThreshold float64,
) (bool, error) {
	if entry == nil {
		return false, fmt.Errorf("store: nil semantic cache entry")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("store: begin semantic insert tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	vec := pgvector.NewVector(entry.Embedding)

	if dedupThreshold > 0 {
		var exists bool
		err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM semantic_cache
				WHERE namespace = $1
				  AND model = $2
				  AND params_hash = $3
				  AND expires_at > now()
				  AND (1 - (embedding <=> $4)) >= $5
			)
		`, entry.Namespace, entry.Model, entry.ParamsHash, vec, dedupThreshold).Scan(&exists)
		if err != nil {
			return false, fmt.Errorf("store: check semantic dedup: %w", err)
		}
		if exists {
			return false, nil
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO semantic_cache (
			namespace, model, params_hash, embedding,
			response, prompt_tokens, completion_tokens, expires_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`,
		entry.Namespace,
		entry.Model,
		entry.ParamsHash,
		vec,
		entry.Response,
		entry.PromptTokens,
		entry.CompletionTokens,
		entry.ExpiresAt,
	)
	if err != nil {
		return false, fmt.Errorf("store: insert semantic_cache: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("store: commit semantic insert tx: %w", err)
	}
	return true, nil
}

// DeleteExpiredSemantic deletes up to batchSize expired rows from semantic_cache
// and returns the number of deleted rows.
func (s *PGStore) DeleteExpiredSemantic(ctx context.Context, batchSize int) (int64, error) {
	if batchSize <= 0 {
		batchSize = 1000
	}
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM semantic_cache
		WHERE id IN (
			SELECT id FROM semantic_cache
			WHERE expires_at <= now()
			LIMIT $1
		)
	`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("store: delete expired semantic_cache: %w", err)
	}
	return tag.RowsAffected(), nil
}
