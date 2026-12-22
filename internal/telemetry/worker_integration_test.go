//go:build integration

package telemetry

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/fluxaro/tachyon/internal/store"
)

func TestTelemetryCopyFromIntegration(t *testing.T) {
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

	pgStore := store.NewPGStore(pool)
	h := sha256.Sum256([]byte("telemetry-test-key"))
	vk := &store.VirtualKey{
		Name:      "tel-key",
		KeyPrefix: "tch-live-tel",
		KeyHash:   h[:],
	}
	if err := pgStore.Create(ctx, vk); err != nil {
		t.Fatal(err)
	}

	p := NewPipeline(NewPGWriter(pgStore), Options{
		QueueSize:     100,
		Workers:       2,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
		SpillPath:     filepath.Join(t.TempDir(), "spill.jsonl"),
		Logger:        discardLogger(),
	})

	for range 25 {
		p.Emit(Event{
			TS:               time.Now().UTC(),
			RequestID:        "req_int",
			KeyID:            vk.ID,
			Model:            "gpt-4o",
			Provider:         "openai",
			UpstreamModel:    "gpt-4o",
			Status:           200,
			Cache:            "none",
			PromptTokens:     10,
			CompletionTokens: 5,
			CostMicroUSD:     1000,
			SpendMicroUSD:    1000,
		})
	}

	closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	st := p.Close(closeCtx)
	if st.Written != 25 {
		t.Fatalf("Written = %d, want 25", st.Written)
	}

	var logCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM request_logs`).Scan(&logCount); err != nil {
		t.Fatal(err)
	}
	if logCount != 25 {
		t.Fatalf("request_logs count = %d, want 25", logCount)
	}

	gotVK, err := pgStore.GetByHash(ctx, h[:])
	if err != nil {
		t.Fatal(err)
	}
	if gotVK.SpentMicroUSD != 25_000 {
		t.Fatalf("SpentMicroUSD = %d, want 25000", gotVK.SpentMicroUSD)
	}
}
