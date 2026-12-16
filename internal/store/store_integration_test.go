//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/pgvector/pgvector-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startPGVector(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	ctr, err := postgres.Run(ctx,
		"pgvector/pgvector:pg16",
		postgres.WithDatabase("tachyon"),
		postgres.WithUsername("tachyon"),
		postgres.WithPassword("tachyon"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start pgvector container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	return dsn
}

func TestStoreMigrationsCRUDAndVectorRoundTrip(t *testing.T) {
	ctx := context.Background()
	dsn := startPGVector(t)

	pool, err := NewPool(ctx, dsn, PoolOptions{})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	// 1. Migrate up -> down -> up idempotency.
	if err := Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("Migrate up 1: %v", err)
	}
	for range 5 {
		if err := Migrate(ctx, pool, "down"); err != nil {
			t.Fatalf("Migrate down: %v", err)
		}
	}
	if err := Migrate(ctx, pool, "up"); err != nil {
		t.Fatalf("Migrate up 2: %v", err)
	}

	if err := VerifyVectorDimension(ctx, pool, DefaultEmbeddingDimension); err != nil {
		t.Fatalf("VerifyVectorDimension(1536): %v", err)
	}
	if err := VerifyVectorDimension(ctx, pool, 768); err == nil {
		t.Fatalf("expected dimension mismatch error for 768")
	}

	// 2. HNSW index exists.
	var idxExists bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_indexes
			WHERE tablename = 'semantic_cache' AND indexname = 'idx_semantic_cache_hnsw'
		)
	`).Scan(&idxExists); err != nil || !idxExists {
		t.Fatalf("HNSW index check failed: exists=%v err=%v", idxExists, err)
	}

	// 3. VirtualKey CRUD + unique key_hash violation.
	st := NewPGStore(pool)
	sum := sha256.Sum256([]byte("sk-tachyon-test-key"))
	vk := &VirtualKey{
		Name:           "dev-key",
		KeyPrefix:      "sk-tach",
		KeyHash:        sum[:],
		AllowedModels:  []string{"gpt-4o"},
		RPMLimit:       60,
		TPMLimit:       100000,
		BudgetMicroUSD: 5_000_000,
	}
	if err := st.Create(ctx, vk); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if vk.ID == "" {
		t.Fatalf("expected populated UUID ID")
	}

	dup := *vk
	if err := st.Create(ctx, &dup); !errors.Is(err, ErrDuplicateKeyHash) {
		t.Fatalf("expected ErrDuplicateKeyHash, got %v", err)
	}

	got, err := st.GetByHash(ctx, sum[:])
	if err != nil || got.Name != "dev-key" {
		t.Fatalf("GetByHash: got=%+v err=%v", got, err)
	}

	if err := st.AddSpend(ctx, vk.ID, 250_000); err != nil {
		t.Fatalf("AddSpend: %v", err)
	}
	got, _ = st.GetByHash(ctx, sum[:])
	if got.SpentMicroUSD != 250_000 {
		t.Fatalf("SpentMicroUSD = %d, want 250000", got.SpentMicroUSD)
	}

	list, err := st.List(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("List: len=%d err=%v", len(list), err)
	}

	if err := st.Revoke(ctx, vk.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	got, _ = st.GetByHash(ctx, sum[:])
	if got.RevokedAt == nil {
		t.Fatalf("expected RevokedAt to be set")
	}

	// 4. pgvector round trip.
	// Re-acquire a connection or ensure vector types are registered after migration.
	pool2, err := NewPool(ctx, dsn, PoolOptions{})
	if err != nil {
		t.Fatalf("NewPool2: %v", err)
	}
	defer pool2.Close()

	vecIn := make([]float32, DefaultEmbeddingDimension)
	vecIn[0] = 0.25
	vecIn[1] = 0.75
	v := pgvector.NewVector(vecIn)
	_, err = pool2.Exec(ctx, `
		INSERT INTO semantic_cache (namespace, model, params_hash, embedding, response, expires_at)
		VALUES ('ns', 'gpt-4o', $1, $2, '{"ok":true}'::jsonb, now() + interval '1 hour')
	`, []byte("hash1"), v)
	if err != nil {
		t.Fatalf("insert vector: %v", err)
	}

	var vOut pgvector.Vector
	if err := pool2.QueryRow(ctx, `SELECT embedding FROM semantic_cache WHERE params_hash = $1`, []byte("hash1")).Scan(&vOut); err != nil {
		t.Fatalf("select vector: %v", err)
	}
	gotSlice := vOut.Slice()
	if len(gotSlice) != DefaultEmbeddingDimension || gotSlice[0] != 0.25 || gotSlice[1] != 0.75 {
		t.Fatalf("vector round-trip mismatch: len=%d [0]=%v [1]=%v", len(gotSlice), gotSlice[0], gotSlice[1])
	}
}
