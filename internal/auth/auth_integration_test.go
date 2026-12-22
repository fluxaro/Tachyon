//go:build integration

package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/fluxaro/tachyon/internal/store"
)

func TestKeygenVerifyIntegration(t *testing.T) {
	ctx := context.Background()
	ctr, err := postgres.Run(ctx,
		"pgvector/pgvector:pg16",
		postgres.WithDatabase("tachyon"),
		postgres.WithUsername("tachyon"),
		postgres.WithPassword("tachyon"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(90*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(ctr) })

	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := store.NewPool(ctx, dsn, store.PoolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if err := store.Migrate(ctx, pool, "up"); err != nil {
		t.Fatal(err)
	}

	raw, prefix, hash, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}

	pgStore := store.NewPGStore(pool)
	vk := &store.VirtualKey{
		Name:          "int-key",
		KeyPrefix:     prefix,
		KeyHash:       hash,
		AllowedModels: []string{"gpt-*"},
		SystemPrompt:  "sys",
	}
	if err := pgStore.Create(ctx, vk); err != nil {
		t.Fatal(err)
	}

	authN := NewAuthenticator(pgStore, Options{})
	p, err := authN.Verify(ctx, "Bearer "+raw)
	if err != nil || p.KeyID != vk.ID {
		t.Fatalf("Verify failed: p=%+v err=%v", p, err)
	}

	if err := pgStore.Revoke(ctx, vk.ID); err != nil {
		t.Fatal(err)
	}
	authN.Invalidate(vk.ID)
	if _, err := authN.Verify(ctx, "Bearer "+raw); !errors.Is(err, ErrRevoked) {
		t.Fatalf("expected ErrRevoked, got %v", err)
	}
}
