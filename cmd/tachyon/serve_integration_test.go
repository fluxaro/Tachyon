//go:build integration

package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/goleak"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/store"
)

func TestServeBootStreamDrainAndShutdownIntegration(t *testing.T) {
	defer goleak.VerifyNone(t,
		goleak.IgnoreTopFunction("github.com/testcontainers/testcontainers-go/modules/postgres.Run"),
		goleak.IgnoreAnyFunction("net/http.(*persistConn).readLoop"),
		goleak.IgnoreAnyFunction("net/http.(*persistConn).writeLoop"),
	)

	ctx := context.Background()
	redisCtr, err := tcredis.Run(ctx, "redis:7")
	require.NoError(t, err)
	defer func() { _ = testcontainers.TerminateContainer(redisCtr) }()
	redisURL, err := redisCtr.ConnectionString(ctx)
	require.NoError(t, err)
	redisAddr := strings.TrimPrefix(redisURL, "redis://")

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
	defer func() { _ = testcontainers.TerminateContainer(pgCtr) }()
	pgDSN, err := pgCtr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	// Run migrations and mint a virtual key before booting serve.
	pool, err := store.NewPool(ctx, pgDSN, store.PoolOptions{})
	require.NoError(t, err)
	require.NoError(t, store.Migrate(ctx, pool, "up"))
	pgStore := store.NewPGStore(pool)
	plain, prefix, hash, err := auth.GenerateKey()
	require.NoError(t, err)
	require.NoError(t, pgStore.Create(ctx, &store.VirtualKey{
		Name:           "e2e-serve",
		KeyPrefix:      prefix,
		KeyHash:        hash,
		AllowedModels:  []string{"gpt-4o"},
		RPMLimit:       100,
		TPMLimit:       100000,
		BudgetMicroUSD: 1_000_000,
	}))
	pool.Close()

	firstChunkSent := make(chan struct{})
	releaseStream := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"up-m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello \"},\"finish_reason\":null}]}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		close(firstChunkSent)
		<-releaseStream
		_, _ = fmt.Fprint(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"up-m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer up.Close()

	cfgPath := filepath.Join(t.TempDir(), "tachyon.yaml")
	cfgYAML := fmt.Sprintf(`
server:
  listen: 127.0.0.1:0
  shutdown_timeout: 5s
  drain_delay: 50ms
providers:
  - name: p1
    type: openai
    base_url: %s
    api_key: sk-test
models:
  - name: gpt-4o
    strategy: weighted
    targets:
      - provider: p1
        upstream_model: up-m
        weight: 1
        input_price_per_mtok_usd: 1.0
        output_price_per_mtok_usd: 2.0
redis:
  addr: %s
postgres:
  dsn: %s
telemetry:
  queue_size: 100
  batch_size: 10
  flush_interval: 100ms
admin:
  enabled: true
  bootstrap_token: admin-e2e-tok
log:
  level: info
  format: json
`, up.URL, redisAddr, pgDSN)
	require.NoError(t, os.WriteFile(cfgPath, []byte(cfgYAML), 0o600))

	serveCtx, cancelServe := context.WithCancel(context.Background())
	readyAddr := make(chan string, 1)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- serveWithContext(serveCtx, cfgPath, readyAddr)
	}()

	var addr string
	select {
	case addr = <-readyAddr:
	case err := <-serveErr:
		t.Fatalf("serve exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for serve")
	}

	// Verify UI is served at /ui/.
	uiResp, err := http.Get("http://" + addr + "/ui/") //nolint:noctx // test URL
	require.NoError(t, err)
	_ = uiResp.Body.Close()
	assert.Equal(t, http.StatusOK, uiResp.StatusCode)

	// Start in-flight streaming request.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+addr+"/v1/chat/completions",
		bytes.NewBufferString(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+plain)
	req.Header.Set("Content-Type", "application/json")

	streamDone := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			streamDone <- "ERR:" + err.Error()
			return
		}
		defer func() { _ = resp.Body.Close() }()
		var sb strings.Builder
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			sb.WriteString(sc.Text())
			sb.WriteByte('\n')
		}
		streamDone <- sb.String()
	}()

	// Wait for first chunk, then trigger SIGTERM equivalent while stream is in flight.
	<-firstChunkSent
	cancelServe()
	time.Sleep(80 * time.Millisecond)
	close(releaseStream)

	body := <-streamDone
	assert.Contains(t, body, "world")
	assert.Contains(t, body, "[DONE]")

	require.NoError(t, <-serveErr)

	// Verify telemetry was flushed to Postgres.
	verifyPool, err := store.NewPool(ctx, pgDSN, store.PoolOptions{})
	require.NoError(t, err)
	defer verifyPool.Close()
	var cnt int
	require.NoError(t, verifyPool.QueryRow(ctx, `SELECT count(*) FROM request_logs`).Scan(&cnt))
	assert.Equal(t, 1, cnt)
}
