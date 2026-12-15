package gateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/router"
)

type testReloadObserver struct {
	successes atomic.Int32
	failures  atomic.Int32
}

func (o *testReloadObserver) OnReloadSuccess(int64) { o.successes.Add(1) }
func (o *testReloadObserver) OnReloadFailure(error) { o.failures.Add(1) }

func TestReloaderValidInvalidRestartWarnAndMidStream(t *testing.T) {
	t.Parallel()

	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"a","object":"chat.completion","created":1,"model":"mA","choices":[{"index":0,"message":{"role":"assistant","content":"from-A"},"finish_reason":"stop"}]}`)
	}))
	defer srvA.Close()

	slowStart := make(chan struct{})
	slowContinue := make(chan struct{})
	srvSlow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part1\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		close(slowStart)
		<-slowContinue
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part2\"}}]}\n\ndata: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer srvSlow.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"b","object":"chat.completion","created":1,"model":"mB","choices":[{"index":0,"message":{"role":"assistant","content":"from-B"},"finish_reason":"stop"}]}`)
	}))
	defer srvB.Close()

	cfg1YAML := fmt.Sprintf(`
server:
  listen: ":8080"
providers:
  - name: A
    type: openai
    base_url: %s
  - name: slow
    type: openai
    base_url: %s
models:
  - name: m
    strategy: weighted
    targets:
      - provider: A
        upstream_model: mA
        weight: 100
  - name: slow-m
    strategy: weighted
    targets:
      - provider: slow
        upstream_model: mSlow
        weight: 100
`, srvA.URL, srvSlow.URL)

	cfg1, err := config.LoadBytes([]byte(cfg1YAML))
	if err != nil {
		t.Fatal(err)
	}
	provs1, err := BuildProviders(cfg1.Providers, "test")
	if err != nil {
		t.Fatal(err)
	}
	tbl1, err := router.BuildTable(cfg1, provs1)
	if err != nil {
		t.Fatal(err)
	}
	r := router.New(tbl1)
	bs := router.NewBreakerSet(router.BreakerConfig{}, []string{"A", "slow"})
	r.Filter = bs.Filter

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	obs := &testReloadObserver{}

	ctx, cancel := context.WithCancel(context.Background())
	rel := NewReloader(ctx, cfg1, provs1, r, bs, ReloaderOptions{
		AppVersion:  "test",
		GracePeriod: 20 * time.Millisecond,
		Logger:      logger,
		Observer:    obs,
	})
	defer func() {
		cancel()
		rel.Wait()
	}()

	gw := NewServer(Deps{
		Logger:   discardLogger(),
		Router:   NewRouterAdapter(r),
		Models:   r.Models(),
		Breakers: bs,
	}, cfg1.Server)

	// Start a slow SSE stream against srvSlow.
	streamDone := make(chan string, 1)
	go func() {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"slow-m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
		gw.Handler().ServeHTTP(rec, req)
		streamDone <- rec.Body.String()
	}()
	<-slowStart

	// 1. Invalid YAML keeps old config and increments failure observer.
	if err := rel.ReloadBytes([]byte(`providers: [invalid`)); err == nil {
		t.Fatal("expected error on invalid YAML")
	}
	if obs.failures.Load() != 1 || rel.Version().Version != 1 {
		t.Fatalf("failures=%d version=%d, want 1/1", obs.failures.Load(), rel.Version().Version)
	}

	// 2. Valid reload switching m -> B and changing server.listen (restart-required warning).
	cfg2YAML := fmt.Sprintf(`
server:
  listen: ":9090"
providers:
  - name: B
    type: openai
    base_url: %s
models:
  - name: m
    strategy: weighted
    targets:
      - provider: B
        upstream_model: mB
        weight: 100
`, srvB.URL)
	if err := rel.ReloadBytes([]byte(cfg2YAML)); err != nil {
		t.Fatalf("ReloadBytes failed: %v", err)
	}
	if obs.successes.Load() != 1 || rel.Version().Version != 2 {
		t.Fatalf("successes=%d version=%d, want 1/2", obs.successes.Load(), rel.Version().Version)
	}
	if !strings.Contains(logBuf.String(), "restart required for") || !strings.Contains(logBuf.String(), "server.listen") {
		t.Fatalf("expected restart-required warning in logs, got: %s", logBuf.String())
	}

	// New request sees B.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	gw.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Tachyon-Provider") != "B" {
		t.Fatalf("expected B after reload, got code=%d prov=%q", rec.Code, rec.Header().Get("X-Tachyon-Provider"))
	}

	// Active slow stream still completes cleanly!
	close(slowContinue)
	streamBody := <-streamDone
	if !strings.Contains(streamBody, "part1") || !strings.Contains(streamBody, "part2") {
		t.Fatalf("active stream broken by reload: %s", streamBody)
	}
}

func TestReloaderConcurrent100Reloads(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"x","object":"chat.completion","created":1,"model":"m1","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srv.Close()

	cfgYAML := fmt.Sprintf(`
providers:
  - name: P
    type: openai
    base_url: %s
models:
  - name: m
    targets:
      - provider: P
        upstream_model: m1
        weight: 100
`, srv.URL)

	cfg, _ := config.LoadBytes([]byte(cfgYAML))
	provs, _ := BuildProviders(cfg.Providers, "test")
	tbl, _ := router.BuildTable(cfg, provs)
	r := router.New(tbl)
	bs := router.NewBreakerSet(router.BreakerConfig{}, []string{"P"})
	r.Filter = bs.Filter

	ctx, cancel := context.WithCancel(context.Background())
	rel := NewReloader(ctx, cfg, provs, r, bs, ReloaderOptions{
		GracePeriod: 5 * time.Millisecond,
		Logger:      discardLogger(),
	})
	defer func() {
		cancel()
		rel.Wait()
	}()

	gw := NewServer(Deps{
		Logger:   discardLogger(),
		Router:   NewRouterAdapter(r),
		Models:   r.Models(),
		Breakers: bs,
	}, cfg.Server)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				rec := httptest.NewRecorder()
				req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
				gw.Handler().ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("request failed during reload: %d", rec.Code)
					return
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 100 {
			if err := rel.ReloadBytes([]byte(cfgYAML)); err != nil {
				t.Errorf("ReloadBytes failed: %v", err)
				return
			}
		}
	}()
	wg.Wait()
}
