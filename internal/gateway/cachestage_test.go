package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
	"github.com/fluxaro/tachyon/internal/telemetry"
)

type memCacheStore struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func newMemCacheStore() *memCacheStore {
	return &memCacheStore{data: make(map[string][]byte)}
}

func (m *memCacheStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[key]
	if !ok {
		return nil, cache.ErrMiss
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, nil
}

func (m *memCacheStore) Set(_ context.Context, key string, val []byte, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(val))
	copy(cp, val)
	m.data[key] = cp
	return nil
}

type stubTelemetry struct {
	mu     sync.Mutex
	events []telemetry.Event
}

func (s *stubTelemetry) Emit(ev telemetry.Event) bool {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
	return true
}

func (s *stubTelemetry) snapshot() []telemetry.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]telemetry.Event, len(s.events))
	copy(cp, s.events)
	return cp
}

type stubLimiter struct {
	mu             sync.Mutex
	reserveCalls   atomic.Int32
	reconcileCalls atomic.Int32
	releaseCalls   atomic.Int32
	rpmUsed        map[string]int32
	rpmLimit       int32
}

func (l *stubLimiter) Reserve(_ context.Context, p auth.Principal, _ int, _ int64) (limiter.Reservation, *limiter.Denial, error) {
	l.reserveCalls.Add(1)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.rpmUsed == nil {
		l.rpmUsed = make(map[string]int32)
	}
	if l.rpmLimit > 0 && l.rpmUsed[p.KeyID] >= l.rpmLimit {
		return limiter.Reservation{}, &limiter.Denial{
			Reason:  "rpm",
			Code:    "rate_limit_exceeded",
			Message: "rpm limit exceeded",
		}, nil
	}
	l.rpmUsed[p.KeyID]++
	return limiter.Reservation{KeyID: p.KeyID}, nil, nil
}

func (l *stubLimiter) Reconcile(_ context.Context, _ limiter.Reservation, _ int, _ int64) error {
	l.reconcileCalls.Add(1)
	return nil
}

func (l *stubLimiter) Release(_ context.Context, _ limiter.Reservation) error {
	l.releaseCalls.Add(1)
	return nil
}

func newFakeOpenAIUpstream(t *testing.T, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req provider.ChatRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		if req.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"id\":\"cmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"up-m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hi\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"cmpl-1","object":"chat.completion","created":1700000000,"model":"up-m","choices":[{"index":0,"message":{"role":"assistant","content":"hi [REDACTED_EMAIL_1]"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestCacheStageBypassAndHotReloadToggle(t *testing.T) {
	t.Parallel()

	var upCalls atomic.Int32
	up := newFakeOpenAIUpstream(t, &upCalls)

	yamlOff := fmt.Sprintf(`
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
cache:
  l1_enabled: false
`, up.URL)

	yamlOn := fmt.Sprintf(`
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
cache:
  l1_enabled: true
`, up.URL)

	cfg, err := config.LoadBytes([]byte(yamlOff))
	require.NoError(t, err)
	provs, err := BuildProviders(cfg.Providers, "test")
	require.NoError(t, err)
	tbl, err := router.BuildTable(cfg, provs)
	require.NoError(t, err)
	rtr := router.New(tbl)

	ctx, cancel := context.WithCancel(context.Background())
	rel := NewReloader(ctx, cfg, provs, rtr, nil, ReloaderOptions{GracePeriod: 10 * time.Millisecond})
	defer func() {
		cancel()
		rel.Wait()
	}()

	l1 := cache.NewL1(newMemCacheStore(), cache.Options{TTL: time.Minute})
	srv := NewServer(Deps{
		Router:      NewRouterAdapter(rtr),
		Models:      rtr.Models(),
		L1:          l1,
		CacheConfig: rel.CacheConfig,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	send := func(headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions",
			bytes.NewBufferString(`{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}`))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}

	// 1. l1_enabled=false -> bypass
	rr1 := send(nil)
	require.Equal(t, http.StatusOK, rr1.Code)
	assert.Equal(t, "bypass", rr1.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(1), upCalls.Load())

	// 2. Hot reload to l1_enabled=true -> miss then hit-l1
	require.NoError(t, rel.ReloadBytes([]byte(yamlOn)))

	rr2 := send(nil)
	require.Equal(t, http.StatusOK, rr2.Code)
	assert.Equal(t, "miss", rr2.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(2), upCalls.Load())

	rr3 := send(nil)
	require.Equal(t, http.StatusOK, rr3.Code)
	assert.Equal(t, "hit-l1", rr3.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(2), upCalls.Load())

	// 3. Cache-Control: no-cache -> bypass
	rr4 := send(map[string]string{"Cache-Control": "no-cache"})
	require.Equal(t, http.StatusOK, rr4.Code)
	assert.Equal(t, "bypass", rr4.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(3), upCalls.Load())
}

func TestCacheStageAuthAllowlistRPMAndMetadataOff(t *testing.T) {
	t.Parallel()

	var upCalls atomic.Int32
	up := newFakeOpenAIUpstream(t, &upCalls)
	prov := provider.NewOpenAI(provider.OpenAIOptions{Name: "p1", BaseURL: up.URL, APIKey: "sk-test"})

	keyPlain1 := "tch-live-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	keyPlain2 := "tch-live-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	authenticator := auth.NewAuthenticator(nil, auth.Options{
		StaticKeys: []store.VirtualKey{
			{
				ID:            "k1",
				Name:          "normal",
				KeyPrefix:     auth.PrefixOf(keyPlain1),
				KeyHash:       auth.HashKey(keyPlain1),
				AllowedModels: []string{"gpt-4o"},
				RPMLimit:      2,
			},
			{
				ID:            "k2",
				Name:          "no-cache-key",
				KeyPrefix:     auth.PrefixOf(keyPlain2),
				KeyHash:       auth.HashKey(keyPlain2),
				AllowedModels: []string{"gpt-4o"},
				Metadata:      json.RawMessage(`{"cache":"off"}`),
			},
		},
	})

	lim := &stubLimiter{rpmLimit: 2}
	tel := &stubTelemetry{}
	l1 := cache.NewL1(newMemCacheStore(), cache.Options{TTL: time.Minute})
	rtr := &staticTestRouter{targets: map[string][]Target{
		"gpt-4o": {{Provider: prov, UpstreamModel: "up-m", Prices: router.Prices{InputMicroUSD: 1000, OutputMicroUSD: 2000}}},
		"other":  {{Provider: prov, UpstreamModel: "up-m"}},
	}}

	srv := NewServer(Deps{
		Router:    rtr,
		Models:    []string{"gpt-4o", "other"},
		Auth:      authenticator,
		Limiter:   lim,
		Telemetry: tel,
		L1:        l1,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	call := func(key, model string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, model)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}

	// Missing auth -> 401
	assert.Equal(t, http.StatusUnauthorized, call("", "gpt-4o").Code)
	// Disallowed model -> 403
	assert.Equal(t, http.StatusForbidden, call(keyPlain1, "other").Code)

	// Key 1 miss -> 200 miss, reconciles once
	rr1 := call(keyPlain1, "gpt-4o")
	require.Equal(t, http.StatusOK, rr1.Code)
	assert.Equal(t, "miss", rr1.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(1), upCalls.Load())
	assert.Equal(t, int32(1), lim.reconcileCalls.Load())

	// Key 1 hit -> 200 hit-l1, releases reservation (no reconcile), increments RPM
	rr2 := call(keyPlain1, "gpt-4o")
	require.Equal(t, http.StatusOK, rr2.Code)
	assert.Equal(t, "hit-l1", rr2.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(1), upCalls.Load())
	assert.Equal(t, int32(1), lim.releaseCalls.Load())
	assert.Equal(t, int32(1), lim.reconcileCalls.Load())

	// Key 1 3rd call -> RPM limit (2) reached even though it would be a cache hit!
	rr3 := call(keyPlain1, "gpt-4o")
	assert.Equal(t, http.StatusTooManyRequests, rr3.Code)

	// Key 2 with metadata.cache=off -> bypasses cache
	rr4 := call(keyPlain2, "gpt-4o")
	require.Equal(t, http.StatusOK, rr4.Code)
	assert.Equal(t, "bypass", rr4.Header().Get(cache.HeaderCacheStatus))
	assert.Equal(t, int32(2), upCalls.Load())

	// Telemetry recorded cache=l1 with CostMicroUSD=0 for the hit.
	evs := tel.snapshot()
	var sawL1 bool
	for _, ev := range evs {
		if ev.Cache == "l1" {
			sawL1 = true
			assert.Equal(t, int64(0), ev.CostMicroUSD)
		}
	}
	assert.True(t, sawL1)
}

type firstWriteRecorder struct {
	*httptest.ResponseRecorder
	firstWrite time.Time
}

func (f *firstWriteRecorder) Write(p []byte) (int, error) {
	if f.firstWrite.IsZero() && len(p) > 0 {
		f.firstWrite = time.Now()
	}
	return f.ResponseRecorder.Write(p)
}

func (f *firstWriteRecorder) Flush() {
	f.ResponseRecorder.Flush()
}

func TestCacheStageStreamTeeFirstTokenLatency(t *testing.T) {
	t.Parallel()

	var upCalls atomic.Int32
	up := newFakeOpenAIUpstream(t, &upCalls)
	prov := provider.NewOpenAI(provider.OpenAIOptions{Name: "p1", BaseURL: up.URL, APIKey: "sk-test"})
	rtr := &staticTestRouter{targets: map[string][]Target{
		"gpt-4o": {{Provider: prov, UpstreamModel: "up-m"}},
	}}

	quietLogger := slog.New(slog.DiscardHandler)
	srvNoCache := NewServer(Deps{
		Logger: quietLogger,
		Router: rtr,
		Models: []string{"gpt-4o"},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	srvWithTee := NewServer(Deps{
		Logger: quietLogger,
		Router: rtr,
		Models: []string{"gpt-4o"},
		L1:     cache.NewL1(newMemCacheStore(), cache.Options{TTL: time.Minute}),
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	measure := func(s *Server, n int) time.Duration {
		durs := make([]time.Duration, 0, n)
		for i := range n {
			body := fmt.Sprintf(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"unique-%d"}]}`, i)
			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
			rr := &firstWriteRecorder{ResponseRecorder: httptest.NewRecorder()}
			start := time.Now()
			s.Handler().ServeHTTP(rr, req)
			require.Equal(t, http.StatusOK, rr.Code)
			require.False(t, rr.firstWrite.IsZero())
			durs = append(durs, rr.firstWrite.Sub(start))
			_, _ = io.ReadAll(rr.Body)
		}
		slices.Sort(durs)
		return durs[len(durs)/2]
	}

	medBase := measure(srvNoCache, 25)
	medTee := measure(srvWithTee, 25)
	overhead := medTee - medBase
	t.Logf("median first-token latency: base=%v tee=%v overhead=%v", medBase, medTee, overhead)
	// Allow headroom for -race instrumentation and CI scheduler jitter; buffering
	// the stream would add tens of milliseconds or more.
	assert.Less(t, overhead, 5*time.Millisecond)
}

type staticTestRouter struct {
	targets map[string][]Target
}

func (s *staticTestRouter) Plan(model string) ([]Target, error) {
	t, ok := s.targets[model]
	if !ok {
		return nil, router.ErrUnknownModel
	}
	return t, nil
}
