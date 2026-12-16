package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/fluxaro/tachyon/internal/admin"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/gateway"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeConfigSource struct {
	cfg *config.Config
}

func (f *fakeConfigSource) RedactedConfig() *config.Config { return f.cfg }
func (f *fakeConfigSource) ReloadVersion() (int64, string) { return 3, "abc123" }

func TestAdminAuthRequiredOnEveryRoute(t *testing.T) {
	t.Parallel()

	h := admin.NewHandler(admin.Deps{
		Enabled:        true,
		BootstrapToken: "super-secret-admin-token",
		ChaosEnabled:   true,
		Chaos:          admin.NewChaosRegistry(nil, nil),
		Live:           admin.NewLiveHub(),
	})

	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/admin/api/overview"},
		{http.MethodGet, "/admin/api/latency"},
		{http.MethodGet, "/admin/api/requests"},
		{http.MethodGet, "/admin/api/requests/req_123"},
		{http.MethodGet, "/admin/api/keys"},
		{http.MethodPost, "/admin/api/keys"},
		{http.MethodPost, "/admin/api/keys/id-1/revoke"},
		{http.MethodPatch, "/admin/api/keys/id-1"},
		{http.MethodGet, "/admin/api/spend"},
		{http.MethodGet, "/admin/api/providers"},
		{http.MethodGet, "/admin/api/live"},
		{http.MethodPost, "/admin/api/chaos"},
		{http.MethodDelete, "/admin/api/chaos/ch_1"},
	}

	for _, rt := range routes {
		t.Run(rt.method+" "+rt.path, func(t *testing.T) {
			t.Parallel()

			// Missing auth
			req1 := httptest.NewRequestWithContext(context.Background(), rt.method, rt.path, nil)
			rr1 := httptest.NewRecorder()
			h.ServeHTTP(rr1, req1)
			assert.Equal(t, http.StatusUnauthorized, rr1.Code)
			assert.Empty(t, rr1.Header().Get("Access-Control-Allow-Origin"))

			// Wrong auth
			req2 := httptest.NewRequestWithContext(context.Background(), rt.method, rt.path, nil)
			req2.Header.Set("Authorization", "Bearer wrong-token")
			rr2 := httptest.NewRecorder()
			h.ServeHTTP(rr2, req2)
			assert.Equal(t, http.StatusUnauthorized, rr2.Code)
		})
	}

	// Disabled admin returns 404.
	disabled := admin.NewHandler(admin.Deps{Enabled: false, BootstrapToken: "super-secret-admin-token"})
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/overview", nil)
	req.Header.Set("Authorization", "Bearer super-secret-admin-token")
	rr := httptest.NewRecorder()
	disabled.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusNotFound, rr.Code)
}

func TestAdminRateLimit(t *testing.T) {
	t.Parallel()

	h := admin.NewHandler(admin.Deps{
		Enabled:        true,
		BootstrapToken: "tok",
		Breakers:       router.NewBreakerSet(router.BreakerConfig{}, []string{"p1"}),
	})

	for i := range 60 {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/providers", nil)
		req.RemoteAddr = "10.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer tok")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		require.Equal(t, http.StatusOK, rr.Code, "request %d", i)
	}

	// 61st request from same IP -> 429
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/providers", nil)
	req.RemoteAddr = "10.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer tok")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusTooManyRequests, rr.Code)
}

func TestLiveHubRingBufferAndSlowSubscriberDrop(t *testing.T) {
	t.Parallel()

	hub := admin.NewLiveHub()
	defer hub.Close()

	// Publish 550 events -> ring keeps last 500.
	for i := range 550 {
		hub.Publish(admin.TraceEvent{
			TS:        time.Now(),
			RequestID: "req",
			Status:    200,
			Tokens:    i,
		})
	}

	recent, fastCh, unsubFast := hub.Subscribe()
	defer unsubFast()
	require.Len(t, recent, 500)
	assert.Equal(t, 50, recent[0].Tokens)
	assert.Equal(t, 549, recent[499].Tokens)

	// Slow subscriber: never reads from slowCh.
	_, slowCh, unsubSlow := hub.Subscribe()
	defer unsubSlow()

	// Publish 100 more events while draining fastCh.
	var received int
	done := make(chan struct{})
	go func() {
		defer close(done)
		for received < 100 {
			ev, ok := <-fastCh
			if !ok {
				return
			}
			_ = ev
			received++
		}
	}()

	for i := range 100 {
		hub.Publish(admin.TraceEvent{Tokens: 600 + i})
	}
	<-done

	assert.Equal(t, 100, received)
	assert.GreaterOrEqual(t, hub.DroppedSubscribers(), int64(1))
	// slowCh must be closed.
	for range slowCh {
	}
}

func TestChaosDisabledByDefaultReturns404(t *testing.T) {
	t.Parallel()

	h := admin.NewHandler(admin.Deps{
		Enabled:        true,
		BootstrapToken: "tok",
		ChaosEnabled:   false,
	})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/admin/api/chaos",
		bytes.NewBufferString(`{"provider":"p1","mode":"error_500","percent":100,"duration":"1m"}`))
	req.Header.Set("Authorization", "Bearer tok")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusNotFound, rr.Code)
}

type stubProv struct {
	name  string
	calls atomic.Int32
}

func (s *stubProv) Name() string { return s.name }
func (s *stubProv) Chat(_ context.Context, req *provider.ChatRequest) (*provider.ChatResponse, error) {
	s.calls.Add(1)
	stop := "stop"
	return &provider.ChatResponse{
		ID:      "cmpl-ok",
		Object:  "chat.completion",
		Model:   req.Model,
		Choices: []provider.Choice{{Message: provider.Message{Role: "assistant", Content: provider.NewTextContent("from-" + s.name)}, FinishReason: &stop}},
	}, nil
}
func (s *stubProv) ChatStream(_ context.Context, _ *provider.ChatRequest) (provider.Stream, error) {
	return nil, errors.New("not implemented")
}
func (s *stubProv) Embed(_ context.Context, _ *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	return nil, errors.New("not implemented")
}

type chaosTestRouter struct {
	targets []gateway.Target
}

func (r *chaosTestRouter) Plan(_ string) ([]gateway.Target, error) {
	return r.targets, nil
}

func TestChaosInjectionFailoverAndAutoExpiry(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	reg := admin.NewChaosRegistry(clock, func() float64 { return 0.0 })
	h := admin.NewHandler(admin.Deps{
		Enabled:        true,
		BootstrapToken: "tok",
		ChaosEnabled:   true,
		Chaos:          reg,
		Clock:          clock,
	})

	// Add 100% error_500 chaos on p1 for 30s via HTTP API.
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/admin/api/chaos",
		bytes.NewBufferString(`{"provider":"p1","mode":"error_500","percent":100,"duration":"30s"}`))
	req.Header.Set("Authorization", "Bearer tok")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusCreated, rr.Code)

	p1 := &stubProv{name: "p1"}
	p2 := &stubProv{name: "p2"}
	wrappedP1 := admin.Wrap(p1, reg)

	gw := gateway.NewServer(gateway.Deps{
		Router: &chaosTestRouter{
			targets: []gateway.Target{
				{Provider: wrappedP1, UpstreamModel: "m1"},
				{Provider: p2, UpstreamModel: "m2"},
			},
		},
		Models: []string{"gpt-4o"},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	// Request 1: chaos on p1 triggers failover to p2 -> 200 OK with X-Tachyon-Failovers: 1.
	chatReq1 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions",
		bytes.NewBufferString(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	chatRR1 := httptest.NewRecorder()
	gw.Handler().ServeHTTP(chatRR1, chatReq1)
	require.Equal(t, http.StatusOK, chatRR1.Code)
	assert.Equal(t, "p2", chatRR1.Header().Get("X-Tachyon-Provider"))
	assert.Equal(t, "1", chatRR1.Header().Get("X-Tachyon-Failovers"))
	assert.Equal(t, int32(0), p1.calls.Load())
	assert.Equal(t, int32(1), p2.calls.Load())

	// Advance fake clock past 30s -> chaos rule auto-expires -> p1 serves directly.
	mu.Lock()
	now = now.Add(31 * time.Second)
	mu.Unlock()

	chatReq2 := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions",
		bytes.NewBufferString(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	chatRR2 := httptest.NewRecorder()
	gw.Handler().ServeHTTP(chatRR2, chatReq2)
	require.Equal(t, http.StatusOK, chatRR2.Code)
	assert.Equal(t, "p1", chatRR2.Header().Get("X-Tachyon-Provider"))
	assert.Equal(t, int32(1), p1.calls.Load())
}

func TestProvidersResponseNoSecrets(t *testing.T) {
	t.Parallel()

	cfg := &config.Config{
		Providers: []config.ProviderConfig{
			{Name: "openai", Type: "openai", BaseURL: "https://api.openai.com/v1", APIKey: "sk-live-secret-key-999"},
		},
		Postgres: config.PostgresConfig{DSN: "postgres://user:supersecretpass@localhost:5432/tachyon"},
		Redis:    config.RedisConfig{Addr: "localhost:6379", Password: "redis-secret-password"},
		Admin:    config.AdminConfig{Enabled: true, BootstrapToken: "admin-bootstrap-secret", MetricsToken: "metrics-secret"},
	}

	h := admin.NewHandler(admin.Deps{
		Enabled:        true,
		BootstrapToken: "admin-bootstrap-secret",
		Breakers:       router.NewBreakerSet(router.BreakerConfig{}, []string{"openai"}),
		Config:         &fakeConfigSource{cfg: cfg},
	})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/providers", nil)
	req.Header.Set("Authorization", "Bearer admin-bootstrap-secret")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	body := rr.Body.String()
	for _, secret := range []string{
		"sk-live-secret-key-999",
		"supersecretpass",
		"redis-secret-password",
		"admin-bootstrap-secret",
		"metrics-secret",
	} {
		assert.NotContains(t, body, secret)
	}
	var parsed map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &parsed))
}
