package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
)

func buildFailoverGateway(
	t *testing.T,
	provs map[string]provider.Provider,
	targets []config.TargetConfig,
	bs *router.BreakerSet,
) *Server {
	t.Helper()
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name:     "m",
			Strategy: "priority",
			Targets:  targets,
		}},
	}
	tbl, err := router.BuildTable(cfg, provs)
	if err != nil {
		t.Fatal(err)
	}
	r := router.New(tbl)
	if bs != nil {
		r.Filter = bs.Filter
	}
	return NewServer(Deps{
		Logger:   discardLogger(),
		Router:   NewRouterAdapter(r),
		Models:   r.Models(),
		Breakers: bs,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})
}

func TestFailoverScenarios(t *testing.T) {
	t.Parallel()

	t.Run("429 on A fails over to B stream", func(t *testing.T) {
		t.Parallel()
		srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "5")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"message":"rate limited"}}`)
		}))
		defer srvA.Close()

		srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"from-B\"}}]}\n\ndata: [DONE]\n\n")
		}))
		defer srvB.Close()

		pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srvA.URL})
		pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvB.URL})
		s := buildFailoverGateway(t,
			map[string]provider.Provider{"A": pA, "B": pB},
			[]config.TargetConfig{
				{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
				{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
			},
			nil,
		)

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
		s.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("X-Tachyon-Provider") != "B" || rec.Header().Get("X-Tachyon-Failovers") != "1" {
			t.Fatalf("headers: provider=%q failovers=%q", rec.Header().Get("X-Tachyon-Provider"), rec.Header().Get("X-Tachyon-Failovers"))
		}
		if !strings.Contains(rec.Body.String(), "from-B") {
			t.Fatalf("body missing from-B: %s", rec.Body.String())
		}
	})

	t.Run("A hangs past TTFT fails over to B", func(t *testing.T) {
		t.Parallel()
		block := make(chan struct{})
		srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-block
		}))
		defer func() { close(block); srvA.Close() }()

		srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
		}))
		defer srvB.Close()

		pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srvA.URL, TTFTTimeout: 60 * time.Millisecond})
		pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvB.URL})
		s := buildFailoverGateway(t,
			map[string]provider.Provider{"A": pA, "B": pB},
			[]config.TargetConfig{
				{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
				{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
			},
			nil,
		)

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
		s.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || rec.Header().Get("X-Tachyon-Provider") != "B" {
			t.Fatalf("code=%d provider=%q", rec.Code, rec.Header().Get("X-Tachyon-Provider"))
		}
	})

	t.Run("A 500 then B 500 then C ok", func(t *testing.T) {
		t.Parallel()
		srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv500.Close()
		srvC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"c","object":"chat.completion","created":1,"model":"mC","choices":[{"index":0,"message":{"role":"assistant","content":"from-C"},"finish_reason":"stop"}]}`)
		}))
		defer srvC.Close()

		pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srv500.URL})
		pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srv500.URL})
		pC := provider.NewOpenAI(provider.OpenAIOptions{Name: "C", BaseURL: srvC.URL})
		s := buildFailoverGateway(t,
			map[string]provider.Provider{"A": pA, "B": pB, "C": pC},
			[]config.TargetConfig{
				{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
				{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
				{Provider: "C", UpstreamModel: "mC", Priority: 3, Weight: 1},
			},
			nil,
		)

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		s.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || rec.Header().Get("X-Tachyon-Failovers") != "2" || rec.Header().Get("X-Tachyon-Provider") != "C" {
			t.Fatalf("code=%d provider=%q failovers=%q", rec.Code, rec.Header().Get("X-Tachyon-Provider"), rec.Header().Get("X-Tachyon-Failovers"))
		}
	})

	t.Run("A 400 returns immediate 400 without failover", func(t *testing.T) {
		t.Parallel()
		var callsB atomic.Int32
		srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"bad prompt"}}`)
		}))
		defer srvA.Close()
		srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			callsB.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srvB.Close()

		pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srvA.URL})
		pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvB.URL})
		s := buildFailoverGateway(t,
			map[string]provider.Provider{"A": pA, "B": pB},
			[]config.TargetConfig{
				{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
				{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
			},
			nil,
		)

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		s.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest || callsB.Load() != 0 {
			t.Fatalf("code=%d callsB=%d, want 400 and 0", rec.Code, callsB.Load())
		}
	})

	t.Run("all fail returns 502 with X-Tachyon-Attempts", func(t *testing.T) {
		t.Parallel()
		srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv500.Close()

		pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srv500.URL})
		pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srv500.URL})
		s := buildFailoverGateway(t,
			map[string]provider.Provider{"A": pA, "B": pB},
			[]config.TargetConfig{
				{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
				{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
			},
			nil,
		)

		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		s.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadGateway || rec.Header().Get("X-Tachyon-Attempts") != "2" {
			t.Fatalf("code=%d attempts=%q", rec.Code, rec.Header().Get("X-Tachyon-Attempts"))
		}
		var errEnv apiErrorEnvelope
		_ = json.Unmarshal(rec.Body.Bytes(), &errEnv)
		if !strings.Contains(errEnv.Error.Message, "A") || !strings.Contains(errEnv.Error.Message, "B") {
			t.Fatalf("error message missing tried providers: %q", errEnv.Error.Message)
		}
	})
}

func TestFailoverBreakerSkipsOpenAndMidRequestKill(t *testing.T) {
	t.Parallel()

	var callsA atomic.Int32
	// Primary upstream kills connection mid-handshake/before first byte!
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		callsA.Add(1)
		hj := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		_ = conn.(*net.TCPConn).SetLinger(0)
		_ = conn.Close()
	}))
	defer srvA.Close()

	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"b","object":"chat.completion","created":1,"model":"mB","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer srvB.Close()

	bs := router.NewBreakerSet(router.BreakerConfig{
		ConsecutiveLimit: 2,
		BaseCooldown:     30 * time.Second,
	}, []string{"A", "B"})

	pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srvA.URL})
	pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvB.URL})
	s := buildFailoverGateway(t,
		map[string]provider.Provider{"A": pA, "B": pB},
		[]config.TargetConfig{
			{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
			{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
		},
		bs,
	)

	// Requests 1 & 2: A is killed mid-request, fails over to B -> zero client errors!
	for i := range 2 {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		s.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("req %d status = %d, want 200", i, rec.Code)
		}
	}
	if callsA.Load() != 2 {
		t.Fatalf("callsA = %d, want 2", callsA.Load())
	}
	if bs.Get("A").State() != router.StateOpen {
		t.Fatalf("expected breaker A to be Open")
	}

	// Request 3: breaker A is Open, so A is skipped completely (callsA stays 2) and B serves directly with 0 failovers.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || callsA.Load() != 2 || rec.Header().Get("X-Tachyon-Failovers") != "0" {
		t.Fatalf("code=%d callsA=%d failovers=%q", rec.Code, callsA.Load(), rec.Header().Get("X-Tachyon-Failovers"))
	}
}

func TestFailoverContextCancelAbortsLoop(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	var callsB atomic.Int32
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cancel()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srvA.Close()
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		callsB.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srvB.Close()

	bs := router.NewBreakerSet(router.BreakerConfig{ConsecutiveLimit: 1}, []string{"A", "B"})
	pA := provider.NewOpenAI(provider.OpenAIOptions{Name: "A", BaseURL: srvA.URL})
	pB := provider.NewOpenAI(provider.OpenAIOptions{Name: "B", BaseURL: srvB.URL})
	s := buildFailoverGateway(t,
		map[string]provider.Provider{"A": pA, "B": pB},
		[]config.TargetConfig{
			{Provider: "A", UpstreamModel: "mA", Priority: 1, Weight: 1},
			{Provider: "B", UpstreamModel: "mB", Priority: 2, Weight: 1},
		},
		bs,
	)

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	s.Handler().ServeHTTP(rec, req)

	if callsB.Load() != 0 {
		t.Fatalf("expected B not to be called after ctx cancel, got %d", callsB.Load())
	}
	if bs.Get("A").State() != router.StateClosed {
		t.Fatalf("expected no permit failure recorded on ctx cancel")
	}
}
