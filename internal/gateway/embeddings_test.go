package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
)

func TestEmbeddingsSingleBatchAndAliasRewrite(t *testing.T) {
	t.Parallel()

	var gotUpstreamModel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req provider.EmbedRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		gotUpstreamModel = req.Model
		w.Header().Set("Content-Type", "application/json")
		data := make([]provider.Embedding, len(req.Input))
		for i := range req.Input {
			data[i] = provider.Embedding{Object: "embedding", Index: i, Embedding: []float32{0.1, 0.2}}
		}
		_ = json.NewEncoder(w).Encode(provider.EmbedResponse{
			Object: "list",
			Data:   data,
			Model:  req.Model,
			Usage:  &provider.Usage{PromptTokens: 4, TotalTokens: 4},
		})
	}))
	defer srv.Close()

	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "openai", BaseURL: srv.URL})
	s := buildFailoverGateway(t,
		map[string]provider.Provider{"openai": p},
		[]config.TargetConfig{{Provider: "openai", UpstreamModel: "text-embedding-3-small", Priority: 1, Weight: 1}},
		nil,
	)

	// Single string input.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"m","input":"hello"}`))
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || gotUpstreamModel != "text-embedding-3-small" {
		t.Fatalf("single: code=%d upstreamModel=%q body=%s", rec.Code, gotUpstreamModel, rec.Body.String())
	}
	var resp provider.EmbedResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Model != "m" || len(resp.Data) != 1 {
		t.Fatalf("unexpected single response: %+v", resp)
	}

	// Batch []string input.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"m","input":["a","b","c"]}`))
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("batch: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Data) != 3 {
		t.Fatalf("batch len(Data) = %d, want 3", len(resp.Data))
	}
}

func TestEmbeddingsFailoverAndErrors(t *testing.T) {
	t.Parallel()

	srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv503.Close()

	srvOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.5]}],"usage":{"prompt_tokens":1,"total_tokens":1}}`)
	}))
	defer srvOK.Close()

	pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srv503.URL})
	pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvOK.URL})
	s := buildFailoverGateway(t,
		map[string]provider.Provider{"A": pA, "B": pB},
		[]config.TargetConfig{
			{Provider: "A", UpstreamModel: "eA", Priority: 1, Weight: 1},
			{Provider: "B", UpstreamModel: "eB", Priority: 2, Weight: 1},
		},
		nil,
	)

	// Failover on 503.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"m","input":"hi"}`))
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Tachyon-Provider") != "B" || rec.Header().Get("X-Tachyon-Failovers") != "1" {
		t.Fatalf("failover: code=%d provider=%q failovers=%q", rec.Code, rec.Header().Get("X-Tachyon-Provider"), rec.Header().Get("X-Tachyon-Failovers"))
	}

	// Unknown model -> 404.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"unknown","input":"hi"}`))
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown model code=%d, want 404", rec.Code)
	}

	// Invalid inputs -> 400.
	largeBatch := make([]string, 257)
	for i := range largeBatch {
		largeBatch[i] = `"x"`
	}
	invalidBodies := []string{
		`{"model":"","input":"hi"}`,
		`{"model":"m","input":""}`,
		`{"model":"m","input":[]}`,
		`{"model":"m","input":[1,2,3]}`,
		fmt.Sprintf(`{"model":"m","input":[%s]}`, strings.Join(largeBatch, ",")),
	}
	for _, body := range invalidBodies {
		rec = httptest.NewRecorder()
		req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(body))
		s.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("body %s -> code=%d, want 400", body[:min(len(body), 40)], rec.Code)
		}
	}
}

type embedRecorderProvider struct {
	name      string
	gotReqs   []provider.EmbedRequest
	errToSend error
}

func (p *embedRecorderProvider) Name() string { return p.name }
func (p *embedRecorderProvider) Chat(context.Context, *provider.ChatRequest) (*provider.ChatResponse, error) {
	return nil, errors.New("not implemented")
}
func (p *embedRecorderProvider) ChatStream(context.Context, *provider.ChatRequest) (provider.Stream, error) {
	return nil, errors.New("not implemented")
}
func (p *embedRecorderProvider) Embed(_ context.Context, req *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	p.gotReqs = append(p.gotReqs, *req)
	if p.errToSend != nil {
		return nil, p.errToSend
	}
	data := make([]provider.Embedding, len(req.Input))
	for i := range req.Input {
		data[i] = provider.Embedding{Object: "embedding", Index: i, Embedding: []float32{0.1, 0.2}}
	}
	return &provider.EmbedResponse{
		Object: "list",
		Data:   data,
		Model:  req.Model,
		Usage:  &provider.Usage{PromptTokens: 12, TotalTokens: 12},
	}, nil
}

func TestEmbeddingsLimiterDenialAndUnavailable(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)
	up := &embedRecorderProvider{name: "openai"}

	// 1. Limiter denies with budget exhaustion -> 429, upstream not called.
	fl := &fakeLimiter{
		reserveFn: func(context.Context, auth.Principal, int, int64) (limiter.Reservation, *limiter.Denial, error) {
			return limiter.Reservation{}, &limiter.Denial{
				Reason:     "budget",
				RetryAfter: 30 * time.Second,
				Code:       "budget_exceeded",
				Message:    "budget exhausted",
			}, nil
		},
	}
	s := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: fl,
		Router: &testRouter{targets: map[string]Target{
			"text-embedding-3-small": {
				Provider:      up,
				UpstreamModel: "text-embedding-3-small",
				Prices:        router.Prices{InputMicroUSD: 20_000},
			},
		}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"text-embedding-3-small","input":"hello"}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-RateLimit-Reason") != "budget" || rec.Header().Get("Retry-After") != "30" {
		t.Fatalf("unexpected rate limit headers: %+v", rec.Header())
	}
	if len(up.gotReqs) != 0 {
		t.Fatalf("upstream called %d times on denial, want 0", len(up.gotReqs))
	}

	// 2. Limiter error -> 503, upstream not called.
	flErr := &fakeLimiter{
		reserveFn: func(context.Context, auth.Principal, int, int64) (limiter.Reservation, *limiter.Denial, error) {
			return limiter.Reservation{}, nil, errors.New("redis down")
		},
	}
	sErr := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: flErr,
		Router: &testRouter{targets: map[string]Target{
			"text-embedding-3-small": {Provider: up, UpstreamModel: "text-embedding-3-small"},
		}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"text-embedding-3-small","input":"hello"}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	sErr.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("limiter error status = %d, want 503", rec.Code)
	}
	if len(up.gotReqs) != 0 {
		t.Fatalf("upstream called %d times on limiter error, want 0", len(up.gotReqs))
	}
}

func TestEmbeddingsRedactionReconcileAndTelemetry(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)
	fl := &fakeLimiter{}
	tel := &stubTelemetry{}
	up := &embedRecorderProvider{name: "openai"}

	s := NewServer(Deps{
		Logger:    discardLogger(),
		Auth:      authN,
		Limiter:   fl,
		Redactor:  privacy.NewRedactor(nil),
		Telemetry: tel,
		Router: &testRouter{targets: map[string]Target{
			"text-embedding-3-small": {
				Provider:      up,
				UpstreamModel: "text-embedding-3-small",
				Prices:        router.Prices{InputMicroUSD: 1_000_000}, // $1 / 1M tok -> 1 micro-USD/tok
			},
		}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	body := `{"model":"text-embedding-3-small","input":["alice@example.com sk-proj-AAAAAAAAAAAAAAAAAAAAAAAA","bob@example.com"],"user":"alice@example.com","dimensions":256}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if len(up.gotReqs) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(up.gotReqs))
	}
	got := up.gotReqs[0]
	for _, in := range got.Input {
		if strings.Contains(in, "alice@example.com") || strings.Contains(in, "bob@example.com") || strings.Contains(in, "sk-proj-") {
			t.Fatalf("unredacted secret leaked to upstream input: %q", in)
		}
	}
	if !strings.Contains(got.Input[0], "[REDACTED_EMAIL_1]") || !strings.Contains(got.Input[0], "[REDACTED_API_KEY_1]") {
		t.Fatalf("expected redaction placeholders in input[0], got %q", got.Input[0])
	}
	if string(got.Extra["user"]) != `"[REDACTED_EMAIL_1]"` {
		t.Fatalf("expected redacted Extra[user], got %s", got.Extra["user"])
	}
	if string(got.Extra["dimensions"]) != "256" {
		t.Fatalf("expected Extra[dimensions]=256, got %s", got.Extra["dimensions"])
	}

	if fl.reserves.Load() != 1 || fl.reconcile.Load() != 1 || fl.releases.Load() != 0 {
		t.Fatalf("limiter counts reserves=%d reconcile=%d releases=%d, want 1/1/0", fl.reserves.Load(), fl.reconcile.Load(), fl.releases.Load())
	}
	if fl.lastToks.Load() != 12 || fl.lastCost.Load() != 12 {
		t.Fatalf("reconciled toks=%d cost=%d, want 12/12", fl.lastToks.Load(), fl.lastCost.Load())
	}

	evs := tel.snapshot()
	if len(evs) != 1 {
		t.Fatalf("telemetry events = %d, want 1", len(evs))
	}
	if evs[0].KeyID != "vk-1" || evs[0].PromptTokens != 12 || evs[0].SpendMicroUSD != 12 || evs[0].Model != "text-embedding-3-small" {
		t.Fatalf("unexpected telemetry event: %+v", evs[0])
	}

	// Upstream failure must release reservation.
	upErr := &embedRecorderProvider{
		name:      "openai",
		errToSend: &provider.ProviderError{Status: http.StatusBadRequest, Retryable: false, Err: errors.New("bad input")},
	}
	flRel := &fakeLimiter{}
	sRel := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: flRel,
		Router: &testRouter{targets: map[string]Target{
			"text-embedding-3-small": {Provider: upErr, UpstreamModel: "text-embedding-3-small"},
		}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"text-embedding-3-small","input":"hi"}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	sRel.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if flRel.reserves.Load() != 1 || flRel.releases.Load() != 1 || flRel.reconcile.Load() != 0 {
		t.Fatalf("failure limiter counts reserves=%d releases=%d reconcile=%d, want 1/1/0", flRel.reserves.Load(), flRel.releases.Load(), flRel.reconcile.Load())
	}
}
