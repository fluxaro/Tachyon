// Package store provides Postgres connection pooling, schema migrations,
// and persistence repositories for Tachyon.
package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	pgxvector "github.com/pgvector/pgvector-go/pgx"
	"github.com/pressly/goose/v3"

	"github.com/fluxaro/tachyon/migrations"
)

// DefaultEmbeddingDimension is the fixed pgvector dimension in semantic_cache.
const DefaultEmbeddingDimension = 1536

// PoolOptions configures the Postgres pgxpool.
type PoolOptions struct {
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
}

// NewPool creates a configured pgxpool.Pool, registers pgvector types when the
// extension is installed, and verifies connectivity with Ping.
func NewPool(ctx context.Context, dsn string, opts PoolOptions) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("store: parse dsn: %w", err)
	}

	if opts.MaxConns > 0 {
		cfg.MaxConns = opts.MaxConns
	} else {
		cfg.MaxConns = 20
	}
	if opts.MinConns > 0 {
		cfg.MinConns = opts.MinConns
	} else {
		cfg.MinConns = 2
	}
	if opts.MaxConnLifetime > 0 {
		cfg.MaxConnLifetime = opts.MaxConnLifetime
	} else {
		cfg.MaxConnLifetime = 30 * time.Minute
	}
	if opts.MaxConnIdleTime > 0 {
		cfg.MaxConnIdleTime = opts.MaxConnIdleTime
	} else {
		cfg.MaxConnIdleTime = 5 * time.Minute
	}

	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		var hasVector bool
		if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'vector')").Scan(&hasVector); err != nil {
			return err
		}
		if hasVector {
			return pgxvector.RegisterTypes(ctx, conn)
		}
		return nil
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: connect pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping postgres: %w", err)
	}
	return pool, nil
}

// Migrate runs embedded goose migrations ("up", "down", or "status") against pool.
func Migrate(ctx context.Context, pool *pgxpool.Pool, direction string) error {
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("store: set goose dialect: %w", err)
	}

	switch direction {
	case "up":
		return goose.UpContext(ctx, db, ".")
	case "down":
		return goose.DownContext(ctx, db, ".")
	case "status":
		return goose.StatusContext(ctx, db, ".")
	default:
		return fmt.Errorf("store: unknown migrate direction %q (want up, down, or status)", direction)
	}
}

// VerifyVectorDimension checks that semantic_cache.embedding has the expected
// vector dimension in Postgres.
func VerifyVectorDimension(ctx context.Context, pool *pgxpool.Pool, expectedDim int) error {
	if expectedDim <= 0 {
		return nil
	}
	var typ string
	err := pool.QueryRow(ctx, `
		SELECT format_type(a.atttypid, a.atttypmod)
		FROM pg_attribute a
		JOIN pg_class c ON a.attrelid = c.oid
		WHERE c.relname = 'semantic_cache' AND a.attname = 'embedding' AND NOT a.attisdropped
	`).Scan(&typ)
	if err != nil {
		return fmt.Errorf("store: check semantic_cache.embedding dimension: %w", err)
	}
	want := fmt.Sprintf("vector(%d)", expectedDim)
	if typ != want {
		return fmt.Errorf("store: semantic_cache.embedding has type %s, expected %s (dimension changes require a new migration)", typ, want)
	}
	return nil
}
