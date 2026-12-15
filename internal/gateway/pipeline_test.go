package gateway

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
)

type fakeLimiter struct {
	reserveFn func(ctx context.Context, p auth.Principal, estTokens int, estCostMicro int64) (limiter.Reservation, *limiter.Denial, error)
	reserves  atomic.Int32
	reconcile atomic.Int32
	releases  atomic.Int32
	lastCost  atomic.Int64
	lastToks  atomic.Int64
}

func (f *fakeLimiter) Reserve(ctx context.Context, p auth.Principal, estTokens int, estCostMicro int64) (limiter.Reservation, *limiter.Denial, error) {
	f.reserves.Add(1)
	if f.reserveFn != nil {
		return f.reserveFn(ctx, p, estTokens, estCostMicro)
	}
	return limiter.Reservation{ID: "r1", KeyID: p.KeyID, EstTokens: estTokens, EstCostMicroUSD: estCostMicro}, nil, nil
}

func (f *fakeLimiter) Reconcile(_ context.Context, _ limiter.Reservation, actualTokens int, actualCostMicro int64) error {
	f.reconcile.Add(1)
	f.lastToks.Store(int64(actualTokens))
	f.lastCost.Store(actualCostMicro)
	return nil
}

func (f *fakeLimiter) Release(_ context.Context, _ limiter.Reservation) error {
	f.releases.Add(1)
	return nil
}

type panicProvider struct{}

func (p *panicProvider) Name() string { return "panic-prov" }
func (p *panicProvider) Chat(context.Context, *provider.ChatRequest) (*provider.ChatResponse, error) {
	panic("boom inside provider")
}
func (p *panicProvider) ChatStream(context.Context, *provider.ChatRequest) (provider.Stream, error) {
	panic("boom inside stream")
}
func (p *panicProvider) Embed(context.Context, *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	return nil, nil
}

func newAuthForTest(t *testing.T) (*auth.Authenticator, string) {
	t.Helper()
	raw, prefix, hash, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	authN := auth.NewAuthenticator(nil, auth.Options{
		Logger: discardLogger(),
		StaticKeys: []store.VirtualKey{{
			ID:             "vk-1",
			Name:           "test",
			KeyPrefix:      prefix,
			KeyHash:        hash,
			AllowedModels:  []string{"*"},
			RPMLimit:       60,
			TPMLimit:       10000,
			BudgetMicroUSD: 1_000_000,
		}},
	})
	return authN, raw
}

func TestPipelineDenialsAndLimiterUnavailable(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)

	// 1. 429 Denial with Retry-After and X-RateLimit-* headers.
	fl := &fakeLimiter{
		reserveFn: func(context.Context, auth.Principal, int, int64) (limiter.Reservation, *limiter.Denial, error) {
			return limiter.Reservation{}, &limiter.Denial{
				Reason:     "rpm",
				RetryAfter: 17 * time.Second,
				Code:       "rate_limit_exceeded",
				Message:    "rpm limit",
			}, nil
		},
	}
	s := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: fl,
		Router:  &testRouter{targets: map[string]Target{"gpt-4o": {Provider: &panicProvider{}, UpstreamModel: "gpt-4o"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "17" || rec.Header().Get("X-RateLimit-Limit-Requests") != "60" || rec.Header().Get("X-RateLimit-Reason") != "rpm" {
		t.Fatalf("unexpected rate limit headers: %+v", rec.Header())
	}

	// 2. Limiter error -> 503.
	flErr := &fakeLimiter{
		reserveFn: func(context.Context, auth.Principal, int, int64) (limiter.Reservation, *limiter.Denial, error) {
			return limiter.Reservation{}, nil, errors.New("redis down")
		},
	}
	s2 := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: flErr,
		Router:  &testRouter{targets: map[string]Target{"gpt-4o": {Provider: &panicProvider{}, UpstreamModel: "gpt-4o"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s2.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("limiter err status = %d, want 503", rec.Code)
	}
}

func TestPipelinePIIStreamRehydrationAndSettlementPaths(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)

	// 1. PII redaction + split placeholder stream rehydration + usage-missing fallback.
	var upstreamSawBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		upstreamSawBody = string(b)

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		events := []string{
			"data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hi [RED\"}}]}\n\n",
			"data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ACTED_EMAIL_1]!\"}}]}\n\n",
			"data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
			"data: [DONE]\n\n",
		}
		for _, ev := range events {
			_, _ = io.WriteString(w, ev)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	fl := &fakeLimiter{}
	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "p1", BaseURL: srv.URL})
	s := NewServer(Deps{
		Logger:   discardLogger(),
		Auth:     authN,
		Limiter:  fl,
		Redactor: privacy.NewRedactor(nil),
		Router: &testRouter{targets: map[string]Target{
			"gpt-4o": {
				Provider:      p,
				UpstreamModel: "gpt-4o",
				Prices:        router.Prices{InputMicroUSD: 1_000_000, OutputMicroUSD: 2_000_000},
			},
		}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"email alice@example.com"}],"stream":true}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(upstreamSawBody, "alice@example.com") {
		t.Fatalf("upstream saw unredacted PII: %s", upstreamSawBody)
	}
	if !strings.Contains(rec.Body.String(), "alice@example.com") {
		t.Fatalf("client did not receive rehydrated email: %s", rec.Body.String())
	}
	if fl.reconcile.Load() != 1 || fl.releases.Load() != 0 {
		t.Fatalf("expected 1 reconcile, 0 release; got %d/%d", fl.reconcile.Load(), fl.releases.Load())
	}
	if fl.lastToks.Load() == 0 {
		t.Fatalf("expected usage-missing fallback to estimate > 0 tokens")
	}

	// 2. Panic in handler still releases reservation exactly once.
	flPanic := &fakeLimiter{}
	sPanic := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: flPanic,
		Router:  &testRouter{targets: map[string]Target{"gpt-4o": {Provider: &panicProvider{}, UpstreamModel: "gpt-4o"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	sPanic.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError || flPanic.releases.Load() != 1 || flPanic.reconcile.Load() != 0 {
		t.Fatalf("panic settlement: code=%d releases=%d reconcile=%d", rec.Code, flPanic.releases.Load(), flPanic.reconcile.Load())
	}
}

func TestPipelineFailoverUsesActualProviderPriceAndClientDisconnectSettles(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)

	// Failover A (expensive) -> B (cheap): actual cost must use B's prices!
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"b","object":"chat.completion","created":1,"model":"mB","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1000,"completion_tokens":1000,"total_tokens":2000}}`)
	}))
	defer srvB.Close()

	fl := &fakeLimiter{}
	pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srvA.URL})
	pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvB.URL})

	// Use direct slice via custom router so both A and B are in Plan.
	multiRouter := &sliceRouter{targets: []Target{
		{Provider: pA, UpstreamModel: "mA", Prices: router.Prices{InputMicroUSD: 100_000_000, OutputMicroUSD: 100_000_000}},
		{Provider: pB, UpstreamModel: "mB", Prices: router.Prices{InputMicroUSD: 1_000_000, OutputMicroUSD: 2_000_000}},
	}}
	s := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: fl,
		Router:  multiRouter,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	// 1000 * 1_000_000 / 1_000_000 + 1000 * 2_000_000 / 1_000_000 = 3000 micro-USD.
	if fl.lastCost.Load() != 3000 {
		t.Fatalf("actual cost = %d, want 3000 (from B's price)", fl.lastCost.Load())
	}

	// Client disconnect mid-stream still settles once.
	block := make(chan struct{})
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-block:
		}
	}))
	defer func() { close(block); slowSrv.Close() }()

	flDisc := &fakeLimiter{}
	pSlow := provider.NewOpenAI(provider.OpenAIOptions{Name: "slow", BaseURL: slowSrv.URL})
	sDisc := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: flDisc,
		Router:  &testRouter{targets: map[string]Target{"m": {Provider: pSlow, UpstreamModel: "m"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})
	gwSrv := httptest.NewServer(sDisc.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	httpReq.Header.Set("Authorization", "Bearer "+rawKey)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	_, _ = br.ReadString('\n')
	cancel()
	_ = resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if flDisc.reconcile.Load() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if flDisc.reconcile.Load() != 1 || flDisc.releases.Load() != 0 {
		t.Fatalf("disconnect settlement: reconcile=%d releases=%d", flDisc.reconcile.Load(), flDisc.releases.Load())
	}
}

type sliceRouter struct {
	targets []Target
}

func (r *sliceRouter) Plan(string) ([]Target, error) { return r.targets, nil }

func OutputMicroUSDPlaceholder() int64 { return 2_000_000 }
