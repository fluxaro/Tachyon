//go:build e2e && integration

package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/gateway"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
	"github.com/fluxaro/tachyon/internal/telemetry"
)

func startM3Infra(t *testing.T) (pgDSN, redisAddr string) {
	t.Helper()
	ctx := context.Background()

	pgCtr, err := postgres.Run(ctx,
		"pgvector/pgvector:pg16",
		postgres.WithDatabase("tachyon"),
		postgres.WithUsername("tachyon"),
		postgres.WithPassword("tachyon"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(45*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pgCtr) })
	pgDSN, err = pgCtr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	rdCtr, err := tcredis.Run(ctx, "redis:7")
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(rdCtr) })
	redisAddr, err = rdCtr.Endpoint(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	return pgDSN, redisAddr
}

func TestM3E2EBudgetBurstStreamDisconnectAndPII(t *testing.T) {
	ctx := context.Background()
	pgDSN, redisAddr := startM3Infra(t)

	pool, err := store.NewPool(ctx, pgDSN, store.PoolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool, "up"); err != nil {
		t.Fatal(err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() { _ = rdb.Close() }()

	// Fake upstream supporting non-stream (exact 10+10 tokens) and stream (with PII echo).
	var upstreamSawPII atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		if strings.Contains(string(bodyBytes), "alice@example.com") {
			upstreamSawPII.Store(true)
		}
		var req provider.ChatRequest
		_ = json.Unmarshal(bodyBytes, &req)

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":10,"total_tokens":20}}`)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		events := []string{
			"data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hi [RED\"}}]}\n\n",
			"data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ACTED_EMAIL_1]\"}}]}\n\n",
			"data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n",
			"data: [DONE]\n\n",
		}
		for _, ev := range events {
			_, _ = io.WriteString(w, ev)
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(2 * time.Millisecond)
		}
	}))
	defer upstream.Close()

	pgStore := store.NewPGStore(pool)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	tel := telemetry.NewPipeline(telemetry.NewPGWriter(pgStore), telemetry.Options{
		QueueSize:     10000,
		Workers:       2,
		BatchSize:     100,
		FlushInterval: 50 * time.Millisecond,
		SpillPath:     filepath.Join(t.TempDir(), "spill.jsonl"),
		Logger:        logger,
	})

	cfg := &config.Config{
		Server: config.ServerConfig{
			Listen:            "127.0.0.1:0",
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       30 * time.Second,
			MaxBodyBytes:      1 << 20,
			ShutdownTimeout:   5 * time.Second,
		},
		Providers: []config.ProviderConfig{{
			Name: "openai", Type: "openai", BaseURL: upstream.URL, APIKey: "sk-test",
			Timeout: 10 * time.Second, TTFTTimeout: 5 * time.Second, MaxIdleConns: 64,
		}},
		Models: []config.ModelConfig{{
			Name: "gpt-4o", Strategy: "weighted",
			Targets: []config.TargetConfig{{
				Provider: "openai", UpstreamModel: "gpt-4o", Weight: 100,
				InputPriceMicroUSD:  1_000_000, // 1 micro-USD/token
				OutputPriceMicroUSD: 1_000_000,
			}},
		}},
	}

	provs, err := gateway.BuildProviders(cfg.Providers, "e2e")
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := router.BuildTable(cfg, provs)
	if err != nil {
		t.Fatal(err)
	}
	r := router.New(tbl)
	lim := limiter.New(rdb, limiter.Options{Logger: logger})
	authN := auth.NewAuthenticator(pgStore, auth.Options{Logger: logger})

	srv := gateway.NewServer(gateway.Deps{
		Logger:    logger,
		Router:    gateway.NewRouterAdapter(r),
		Models:    r.Models(),
		Auth:      authN,
		Limiter:   lim,
		Redactor:  privacy.NewRedactor(nil),
		Telemetry: tel,
	}, cfg.Server)

	srvCtx, srvCancel := context.WithCancel(context.Background())
	srvErrCh := make(chan error, 1)
	go func() { srvErrCh <- srv.Run(srvCtx) }()

	var addr string
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		if addr = srv.Addr(); addr != "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if addr == "" {
		t.Fatal("server did not bind")
	}

	// 1. Mint key with budget for exactly 100 requests (prompt="hello world" -> 9 tokens + max_tokens=11 -> 20 micro-USD, actual=20).
	rawKey1, prefix1, hash1, _ := auth.GenerateKey()
	vk1 := &store.VirtualKey{
		Name:           "burst-100",
		KeyPrefix:      prefix1,
		KeyHash:        hash1,
		AllowedModels:  []string{"*"},
		BudgetMicroUSD: 2000,
	}
	if err := pgStore.Create(ctx, vk1); err != nil {
		t.Fatal(err)
	}

	client := &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 128},
		Timeout:   30 * time.Second,
	}
	defer client.CloseIdleConnections()

	// Warm up offline BPE dictionary once before timing the 500-goroutine burst under -race.
	_ = limiter.CountPromptTokens(&provider.ChatRequest{
		Model:    "gpt-4o",
		Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("hello world")}},
	})

	var ok200, err429 atomic.Int32
	var wg sync.WaitGroup
	payload := `{"model":"gpt-4o","messages":[{"role":"user","content":"hello world"}],"max_tokens":11}`
	for range 500 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(payload))
			req.Header.Set("Authorization", "Bearer "+rawKey1)
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				t.Errorf("request err: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusOK:
				ok200.Add(1)
			case http.StatusTooManyRequests:
				err429.Add(1)
			default:
				t.Errorf("unexpected status %d", resp.StatusCode)
			}
		}()
	}
	wg.Wait()

	if ok200.Load() != 100 || err429.Load() != 400 {
		t.Fatalf("500 burst: 200=%d 429=%d, want 100/400", ok200.Load(), err429.Load())
	}

	budgetVal, err := rdb.Get(ctx, "{"+vk1.ID+"}:budget").Int64()
	if err != nil || budgetVal != 2000 {
		t.Fatalf("Redis budget = %d (err=%v), want 2000", budgetVal, err)
	}

	// 2. Streaming requests with 10% client disconnects + PII rehydration.
	rawKey2, prefix2, hash2, _ := auth.GenerateKey()
	vk2 := &store.VirtualKey{
		Name:           "stream-pii",
		KeyPrefix:      prefix2,
		KeyHash:        hash2,
		AllowedModels:  []string{"*"},
		BudgetMicroUSD: 100_000,
	}
	if err := pgStore.Create(ctx, vk2); err != nil {
		t.Fatal(err)
	}

	var piiChecked atomic.Bool
	for i := range 50 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			reqCtx, reqCancel := context.WithCancel(ctx)
			defer reqCancel()

			body := `{"model":"gpt-4o","messages":[{"role":"user","content":"email alice@example.com"}],"max_tokens":10,"stream":true}`
			req, _ := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+rawKey2)
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				return
			}
			br := bufio.NewReader(resp.Body)
			if idx%10 == 0 {
				_, _ = br.ReadString('\n')
				reqCancel()
				_ = resp.Body.Close()
				return
			}
			all, _ := io.ReadAll(br)
			_ = resp.Body.Close()
			if strings.Contains(string(all), "alice@example.com") {
				piiChecked.Store(true)
			}
		}(i)
	}
	wg.Wait()

	if upstreamSawPII.Load() {
		t.Fatal("upstream saw unredacted PII")
	}
	if !piiChecked.Load() {
		t.Fatal("client did not receive rehydrated PII")
	}

	// Allow in-flight detached settlements to finish, then verify 0 resv:* keys remain.
	time.Sleep(150 * time.Millisecond)
	resvKeys, err := rdb.Keys(ctx, "{"+vk2.ID+"}:resv:*").Result()
	if err != nil || len(resvKeys) != 0 {
		t.Fatalf("leaked reservation keys: %v (err=%v)", resvKeys, err)
	}

	// Graceful shutdown -> telemetry drains -> request_logs has 100 + 50 rows (at least 100 for vk1).
	srvCancel()
	if err := <-srvErrCh; err != nil {
		t.Fatalf("server Run: %v", err)
	}
	closeCtx, closeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer closeCancel()
	tel.Close(closeCtx)

	var vk1Logs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM request_logs WHERE key_id = $1::uuid`, vk1.ID).Scan(&vk1Logs); err != nil {
		t.Fatal(err)
	}
	if vk1Logs != 100 {
		t.Fatalf("request_logs for vk1 = %d, want 100", vk1Logs)
	}
}

func TestM3E2ERedisFailClosedAndFailOpen(t *testing.T) {
	ctx := context.Background()
	rdCtr, err := tcredis.Run(ctx, "redis:7")
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	ep, err := rdCtr.Endpoint(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: ep})
	defer func() { _ = rdb.Close() }()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"1","object":"chat.completion","created":1,"model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer upstream.Close()

	rawKey, prefix, hash, _ := auth.GenerateKey()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	authN := auth.NewAuthenticator(nil, auth.Options{
		Logger: logger,
		StaticKeys: []store.VirtualKey{{
			ID: "rk-1", KeyPrefix: prefix, KeyHash: hash, AllowedModels: []string{"*"},
		}},
	})
	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "openai", BaseURL: upstream.URL})
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name: "gpt-4o", Strategy: "weighted",
			Targets: []config.TargetConfig{{Provider: "openai", UpstreamModel: "gpt-4o", Weight: 100}},
		}},
	}
	tbl, _ := router.BuildTable(cfg, map[string]provider.Provider{"openai": p})
	r := router.New(tbl)

	srvClosed := gateway.NewServer(gateway.Deps{
		Logger:  logger,
		Router:  gateway.NewRouterAdapter(r),
		Auth:    authN,
		Limiter: limiter.New(rdb, limiter.Options{FailMode: limiter.FailClosed, Logger: logger}),
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	srvOpen := gateway.NewServer(gateway.Deps{
		Logger:  logger,
		Router:  gateway.NewRouterAdapter(r),
		Auth:    authN,
		Limiter: limiter.New(rdb, limiter.Options{FailMode: limiter.FailOpen, Logger: logger}),
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	// Before kill: 200 OK.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	srvClosed.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("before kill = %d, want 200", rec.Code)
	}

	// Kill Redis container mid-test.
	if err := testcontainers.TerminateContainer(rdCtr); err != nil {
		t.Fatal(err)
	}

	// FailClosed -> 503.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	srvClosed.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("after kill (closed) = %d, want 503", rec.Code)
	}

	// FailOpen -> 200.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	srvOpen.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("after kill (open) = %d, want 200", rec.Code)
	}
}
