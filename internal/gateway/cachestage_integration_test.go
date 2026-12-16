//go:build integration

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
)

func startTestRedisAndPG(t *testing.T) (*redis.Client, string) {
	t.Helper()
	ctx := context.Background()

	redisCtr, err := tcredis.Run(ctx, "redis:7")
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(redisCtr) })
	redisConn, err := redisCtr.ConnectionString(ctx)
	require.NoError(t, err)
	opts, err := redis.ParseURL(redisConn)
	require.NoError(t, err)
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })

	pgCtr, err := postgres.Run(ctx,
		"pgvector/pgvector:pg16",
		postgres.WithDatabase("tachyon"),
		postgres.WithUsername("tachyon"),
		postgres.WithPassword("tachyon"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(30*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pgCtr) })
	dsn, err := pgCtr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	return rdb, dsn
}

type deterministicEmbedProvider struct{}

func (d *deterministicEmbedProvider) Name() string { return "embed" }
func (d *deterministicEmbedProvider) Chat(_ context.Context, _ *provider.ChatRequest) (*provider.ChatResponse, error) {
	return nil, nil
}
func (d *deterministicEmbedProvider) ChatStream(_ context.Context, _ *provider.ChatRequest) (provider.Stream, error) {
	return nil, nil
}
func (d *deterministicEmbedProvider) Embed(_ context.Context, req *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	v := make([]float32, store.DefaultEmbeddingDimension)
	txt := ""
	if len(req.Input) > 0 {
		txt = req.Input[0]
	}
	// Paraphrased prompt gets cosine ~0.98 with base prompt.
	if strings.Contains(txt, "please tell me") {
		sim := 0.98
		v[0] = float32(sim)
		v[1] = float32(math.Sqrt(1.0 - sim*sim))
	} else {
		v[0] = 1.0
	}
	return &provider.EmbedResponse{Data: []provider.Embedding{{Index: 0, Embedding: v}}}, nil
}

type embedPlannerStub struct {
	prov provider.Provider
}

func (e *embedPlannerStub) PlanEmbed(_ string) ([]cache.EmbedTarget, error) {
	return []cache.EmbedTarget{{ProviderName: "embed", Provider: e.prov, UpstreamModel: "text-embedding-3-small"}}, nil
}

func TestCacheStageFullPipelineIntegration(t *testing.T) {
	ctx := context.Background()
	rdb, dsn := startTestRedisAndPG(t)

	pool, err := store.NewPool(ctx, dsn, store.PoolOptions{})
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, store.Migrate(ctx, pool, "up"))

	pg := store.NewPGStore(pool)

	var upCalls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upCalls.Add(1)
		var req provider.ChatRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		// Upstream must never see raw PII.
		txt := req.Messages[0].Content.Text()
		assert.NotContains(t, txt, "alice@example.com")
		assert.Contains(t, txt, "[REDACTED_EMAIL_1]")

		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"cmpl-int","object":"chat.completion","created":1700000000,"model":"up-m","choices":[{"index":0,"message":{"role":"assistant","content":"Contact [REDACTED_EMAIL_1]"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`)
	}))
	defer up.Close()

	keyPlain := "tch-live-cccccccccccccccccccccccccccccccc"
	vk := &store.VirtualKey{
		Name:           "int-key",
		KeyPrefix:      auth.PrefixOf(keyPlain),
		KeyHash:        auth.HashKey(keyPlain),
		AllowedModels:  []string{"gpt-4o"},
		RPMLimit:       100,
		TPMLimit:       100000,
		BudgetMicroUSD: 1_000_000,
	}
	require.NoError(t, pg.Create(ctx, vk))

	authenticator := auth.NewAuthenticator(pg, auth.Options{})
	lim := limiter.New(rdb, limiter.Options{})
	red := privacy.NewRedactor(privacy.DefaultDetectors())
	tel := &stubTelemetry{}

	l1 := cache.NewL1(cache.NewRedisStore(rdb), cache.Options{TTL: time.Minute})
	emb := cache.NewEmbedder(&embedPlannerStub{prov: &deterministicEmbedProvider{}}, nil, cache.EmbedOptions{Model: "embed"})
	l2 := cache.NewL2(pg, emb, cache.L2Options{Threshold: 0.96, TTL: time.Minute})
	defer func() { require.NoError(t, l2.Close(context.Background())) }()

	prov := provider.NewOpenAI(provider.OpenAIOptions{Name: "p1", BaseURL: up.URL, APIKey: "sk-test"})
	rtr := &staticTestRouter{targets: map[string][]Target{
		"gpt-4o": {{Provider: prov, UpstreamModel: "up-m", Prices: router.Prices{InputMicroUSD: 1_000_000, OutputMicroUSD: 2_000_000}}},
	}}

	srv := NewServer(Deps{
		Router:    rtr,
		Models:    []string{"gpt-4o"},
		Auth:      authenticator,
		Limiter:   lim,
		Redactor:  red,
		Telemetry: tel,
		L1:        l1,
		L2:        l2,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	call := func(prompt string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"model":"gpt-4o","temperature":0.1,"messages":[{"role":"user","content":%q}]}`, prompt)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+keyPlain)
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}

	// 1. Miss (Alice)
	rr1 := call("Email alice@example.com")
	require.Equal(t, http.StatusOK, rr1.Code)
	assert.Equal(t, "miss", rr1.Header().Get(cache.HeaderCacheStatus))
	assert.Contains(t, rr1.Body.String(), "alice@example.com")
	assert.Equal(t, int32(1), upCalls.Load())

	budgetAfterMiss, err := rdb.Get(ctx, fmt.Sprintf("{%s}:budget", vk.ID)).Int64()
	require.NoError(t, err)
	assert.Greater(t, budgetAfterMiss, int64(0))

	// 2. L1 Hit (Bob, same redacted prompt)
	rr2 := call("Email bob@example.com")
	require.Equal(t, http.StatusOK, rr2.Code)
	assert.Equal(t, "hit-l1", rr2.Header().Get(cache.HeaderCacheStatus))
	assert.Contains(t, rr2.Body.String(), "bob@example.com")
	assert.Equal(t, int32(1), upCalls.Load())

	budgetAfterL1, err := rdb.Get(ctx, fmt.Sprintf("{%s}:budget", vk.ID)).Int64()
	require.NoError(t, err)
	assert.Equal(t, budgetAfterMiss, budgetAfterL1)

	// Wait for async L2 write to land in Postgres.
	require.Eventually(t, func() bool {
		var cnt int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM semantic_cache WHERE namespace = $1`, vk.ID).Scan(&cnt)
		return cnt == 1
	}, 3*time.Second, 50*time.Millisecond)

	// 3. L2 Hit (Carol, paraphrased prompt -> different L1 key, cosine 0.98 >= 0.96)
	rr3 := call("please tell me carol@example.com")
	require.Equal(t, http.StatusOK, rr3.Code)
	assert.Equal(t, "hit-l2", rr3.Header().Get(cache.HeaderCacheStatus))
	assert.NotEmpty(t, rr3.Header().Get(cache.HeaderCacheSimilarity))
	assert.Contains(t, rr3.Body.String(), "carol@example.com")
	assert.Equal(t, int32(1), upCalls.Load())

	budgetAfterL2, err := rdb.Get(ctx, fmt.Sprintf("{%s}:budget", vk.ID)).Int64()
	require.NoError(t, err)
	assert.Equal(t, budgetAfterMiss, budgetAfterL2)

	// Verify telemetry events: none, l1 (cost 0), l2 (cost 0).
	evs := tel.snapshot()
	require.Len(t, evs, 3)
	assert.Equal(t, "none", evs[0].Cache)
	assert.Equal(t, "l1", evs[1].Cache)
	assert.Equal(t, int64(0), evs[1].CostMicroUSD)
	assert.Equal(t, "l2", evs[2].Cache)
	assert.Equal(t, int64(0), evs[2].CostMicroUSD)
}
