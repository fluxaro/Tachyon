package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrNotFound is returned when a requested record does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrDuplicateKeyHash is returned when inserting a virtual key whose hash already exists.
	ErrDuplicateKeyHash = errors.New("store: duplicate key_hash")
)

// VirtualKey represents a persisted virtual API key record.
// Secret key material is never stored; only KeyPrefix and SHA-256 KeyHash are persisted.
type VirtualKey struct {
	ID             string
	Name           string
	KeyPrefix      string
	KeyHash        []byte
	AllowedModels  []string
	RPMLimit       int
	TPMLimit       int
	BudgetMicroUSD int64
	SpentMicroUSD  int64
	SystemPrompt   string
	CacheNamespace string
	AuditEnabled   bool
	TeamID         string
	ExpiresAt      *time.Time
	RevokedAt      *time.Time
	CreatedAt      time.Time
	Metadata       json.RawMessage
}

// VirtualKeyStore defines persistence operations for virtual API keys.
type VirtualKeyStore interface {
	Create(ctx context.Context, k *VirtualKey) error
	GetByHash(ctx context.Context, keyHash []byte) (*VirtualKey, error)
	List(ctx context.Context) ([]VirtualKey, error)
	Revoke(ctx context.Context, id string) error
	AddSpend(ctx context.Context, id string, microUSD int64) error
}

// PGStore implements VirtualKeyStore backed by Postgres via pgxpool.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a PGStore using pool.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// Create inserts a new VirtualKey and populates ID and CreatedAt.
func (s *PGStore) Create(ctx context.Context, k *VirtualKey) error {
	var meta any
	if len(k.Metadata) > 0 {
		meta = k.Metadata
	}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO virtual_keys (
			name, key_prefix, key_hash, allowed_models,
			rpm_limit, tpm_limit, budget_micro_usd, spent_micro_usd,
			system_prompt, cache_namespace, audit_enabled, team_id, expires_at, metadata
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULLIF($12, '')::uuid, $13, $14)
		RETURNING id::text, created_at
	`,
		k.Name, k.KeyPrefix, k.KeyHash, k.AllowedModels,
		k.RPMLimit, k.TPMLimit, k.BudgetMicroUSD, k.SpentMicroUSD,
		k.SystemPrompt, k.CacheNamespace, k.AuditEnabled, k.TeamID, k.ExpiresAt, meta,
	).Scan(&k.ID, &k.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return fmt.Errorf("%w: %w", ErrDuplicateKeyHash, err)
		}
		return fmt.Errorf("store: create virtual key: %w", err)
	}
	return nil
}

// GetByHash looks up a VirtualKey by its SHA-256 key_hash.
func (s *PGStore) GetByHash(ctx context.Context, keyHash []byte) (*VirtualKey, error) {
	var k VirtualKey
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, name, key_prefix, key_hash, allowed_models,
		       rpm_limit, tpm_limit, budget_micro_usd, spent_micro_usd,
		       system_prompt, cache_namespace, audit_enabled, COALESCE(team_id::text, ''), expires_at, revoked_at, created_at, metadata
		FROM virtual_keys
		WHERE key_hash = $1
	`, keyHash).Scan(
		&k.ID, &k.Name, &k.KeyPrefix, &k.KeyHash, &k.AllowedModels,
		&k.RPMLimit, &k.TPMLimit, &k.BudgetMicroUSD, &k.SpentMicroUSD,
		&k.SystemPrompt, &k.CacheNamespace, &k.AuditEnabled, &k.TeamID, &k.ExpiresAt, &k.RevokedAt, &k.CreatedAt, &k.Metadata,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: get virtual key by hash: %w", err)
	}
	return &k, nil
}

// List returns all VirtualKeys ordered by created_at descending.
func (s *PGStore) List(ctx context.Context) ([]VirtualKey, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, name, key_prefix, key_hash, allowed_models,
		       rpm_limit, tpm_limit, budget_micro_usd, spent_micro_usd,
		       system_prompt, cache_namespace, audit_enabled, COALESCE(team_id::text, ''), expires_at, revoked_at, created_at, metadata
		FROM virtual_keys
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list virtual keys: %w", err)
	}
	defer rows.Close()

	var out []VirtualKey
	for rows.Next() {
		var k VirtualKey
		if err := rows.Scan(
			&k.ID, &k.Name, &k.KeyPrefix, &k.KeyHash, &k.AllowedModels,
			&k.RPMLimit, &k.TPMLimit, &k.BudgetMicroUSD, &k.SpentMicroUSD,
			&k.SystemPrompt, &k.CacheNamespace, &k.AuditEnabled, &k.TeamID, &k.ExpiresAt, &k.RevokedAt, &k.CreatedAt, &k.Metadata,
		); err != nil {
			return nil, fmt.Errorf("store: scan virtual key: %w", err)
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list virtual keys rows: %w", err)
	}
	return out, nil
}

// Revoke marks the VirtualKey identified by id as revoked.
func (s *PGStore) Revoke(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE virtual_keys SET revoked_at = now() WHERE id = $1::uuid AND revoked_at IS NULL
	`, id)
	if err != nil {
		return fmt.Errorf("store: revoke virtual key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// AddSpend atomically increments spent_micro_usd for the VirtualKey identified by id.
func (s *PGStore) AddSpend(ctx context.Context, id string, microUSD int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE virtual_keys SET spent_micro_usd = spent_micro_usd + $2 WHERE id = $1::uuid
	`, id, microUSD)
	if err != nil {
		return fmt.Errorf("store: add spend: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
