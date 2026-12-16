//go:build integration

package cache_test

import (
	"context"
	"encoding/json"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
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
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	return dsn
}

func unitVecWithCosine(sim float64) []float32 {
	v := make([]float32, store.DefaultEmbeddingDimension)
	v[0] = float32(sim)
	v[1] = float32(math.Sqrt(1.0 - sim*sim))
	return v
}

type scriptedEmbedProvider struct {
	mu  sync.Mutex
	vec []float32
}

func (s *scriptedEmbedProvider) Name() string { return "scripted" }
func (s *scriptedEmbedProvider) Chat(_ context.Context, _ *provider.ChatRequest) (*provider.ChatResponse, error) {
	return nil, nil
}
func (s *scriptedEmbedProvider) ChatStream(_ context.Context, _ *provider.ChatRequest) (provider.Stream, error) {
	return nil, nil
}
func (s *scriptedEmbedProvider) Embed(_ context.Context, _ *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	s.mu.Lock()
	cp := make([]float32, len(s.vec))
	copy(cp, s.vec)
	s.mu.Unlock()
	return &provider.EmbedResponse{
		Data: []provider.Embedding{{Index: 0, Embedding: cp}},
	}, nil
}

func (s *scriptedEmbedProvider) setVec(v []float32) {
	s.mu.Lock()
	s.vec = v
	s.mu.Unlock()
}

func TestL2SemanticCacheIntegration(t *testing.T) {
	ctx := context.Background()
	dsn := startPGVector(t)

	pool, err := store.NewPool(ctx, dsn, store.PoolOptions{})
	require.NoError(t, err)
	defer pool.Close()

	require.NoError(t, store.Migrate(ctx, pool, "up"))
	require.NoError(t, store.VerifyVectorDimension(ctx, pool, store.DefaultEmbeddingDimension))
	require.Error(t, store.VerifyVectorDimension(ctx, pool, 768))

	pg := store.NewPGStore(pool)
	embProv := &scriptedEmbedProvider{vec: unitVecWithCosine(1.0)}
	emb := cache.NewEmbedder(
		&fakeEmbedPlanner{targets: []cache.EmbedTarget{{ProviderName: "scripted", Provider: embProv, UpstreamModel: "text-embedding-3-small"}}},
		nil,
		cache.EmbedOptions{Model: "embed", ExpectedDim: store.DefaultEmbeddingDimension},
	)

	stop := "stop"
	storedEntry := &cache.Entry{
		Version: cache.Version,
		Model:   "gpt-4o",
		Chunks: []provider.Chunk{{
			ID:      "chatcmpl-1",
			Model:   "gpt-4o",
			Choices: []provider.ChunkChoice{{Delta: provider.Delta{Role: "assistant", Content: "cached answer"}, FinishReason: &stop}},
		}},
	}
	rawEntry, err := json.Marshal(storedEntry)
	require.NoError(t, err)

	maxTok100 := 100
	maxTok200 := 200
	reqBase := &provider.ChatRequest{
		Model:     "gpt-4o",
		MaxTokens: &maxTok100,
		Messages:  []provider.Message{{Role: "user", Content: provider.NewTextContent("what is tachyon?")}},
	}
	paramsHash, err := cache.ParamsHash(reqBase)
	require.NoError(t, err)

	// Insert base vector [1, 0, ...]
	inserted, err := pg.InsertSemantic(ctx, &store.SemanticCacheEntry{
		Namespace:  "ns-1",
		Model:      "gpt-4o",
		ParamsHash: paramsHash,
		Embedding:  unitVecWithCosine(1.0),
		Response:   rawEntry,
		ExpiresAt:  time.Now().Add(time.Hour),
	}, cache.DefaultL2DedupThreshold)
	require.NoError(t, err)
	assert.True(t, inserted)

	// Dedup: similarity 0.998 >= 0.995 must skip insert.
	insertedDup, err := pg.InsertSemantic(ctx, &store.SemanticCacheEntry{
		Namespace:  "ns-1",
		Model:      "gpt-4o",
		ParamsHash: paramsHash,
		Embedding:  unitVecWithCosine(0.998),
		Response:   rawEntry,
		ExpiresAt:  time.Now().Add(time.Hour),
	}, cache.DefaultL2DedupThreshold)
	require.NoError(t, err)
	assert.False(t, insertedDup)

	l2 := cache.NewL2(pg, emb, cache.L2Options{
		Threshold:       0.96,
		JanitorInterval: 50 * time.Millisecond,
	})
	defer func() { require.NoError(t, l2.Close(context.Background())) }()

	// 0.959 -> miss
	embProv.setVec(unitVecWithCosine(0.959))
	res, hit := l2.Lookup(ctx, "ns-1", "gpt-4o", reqBase)
	assert.False(t, hit)
	assert.Nil(t, res)

	// 0.961 -> hit
	embProv.setVec(unitVecWithCosine(0.961))
	res, hit = l2.Lookup(ctx, "ns-1", "gpt-4o", reqBase)
	require.True(t, hit)
	require.NotNil(t, res)
	assert.InDelta(t, 0.961, res.Similarity, 0.001)

	// Namespace isolation -> miss
	_, hit = l2.Lookup(ctx, "ns-other", "gpt-4o", reqBase)
	assert.False(t, hit)

	// Model isolation -> miss
	_, hit = l2.Lookup(ctx, "ns-1", "gpt-4o-mini", reqBase)
	assert.False(t, hit)

	// Params isolation -> miss
	reqDiffParams := *reqBase
	reqDiffParams.MaxTokens = &maxTok200
	_, hit = l2.Lookup(ctx, "ns-1", "gpt-4o", &reqDiffParams)
	assert.False(t, hit)

	// TTL expiry + janitor cleanup
	insertedExp, err := pg.InsertSemantic(ctx, &store.SemanticCacheEntry{
		Namespace:  "ns-exp",
		Model:      "gpt-4o",
		ParamsHash: paramsHash,
		Embedding:  unitVecWithCosine(1.0),
		Response:   rawEntry,
		ExpiresAt:  time.Now().Add(-time.Second),
	}, 0)
	require.NoError(t, err)
	assert.True(t, insertedExp)

	// Expired row is not returned by lookup, and janitor deletes it.
	embProv.setVec(unitVecWithCosine(1.0))
	_, hit = l2.Lookup(ctx, "ns-exp", "gpt-4o", reqBase)
	assert.False(t, hit)

	require.Eventually(t, func() bool {
		var cnt int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM semantic_cache WHERE namespace = 'ns-exp'`).Scan(&cnt); err != nil {
			return false
		}
		return cnt == 0
	}, 3*time.Second, 50*time.Millisecond)
}
