package gateway

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
	"github.com/fluxaro/tachyon/internal/telemetry"
)

func TestMetricsEndpointAuthAndExposition(t *testing.T) {
	t.Parallel()

	var upCalls atomic.Int32
	up := newFakeOpenAIUpstream(t, &upCalls)
	prov := provider.NewOpenAI(provider.OpenAIOptions{Name: "p1", BaseURL: up.URL, APIKey: "sk-test"})

	reg := prometheus.NewRegistry()
	metrics := telemetry.NewMetrics(reg)
	bs := router.NewBreakerSet(router.BreakerConfig{}, []string{"p1"})

	srv := NewServer(Deps{
		Router: &staticTestRouter{targets: map[string][]Target{
			"gpt-4o": {{Provider: prov, UpstreamModel: "up-m", Prices: router.Prices{InputMicroUSD: 1000, OutputMicroUSD: 2000}}},
		}},
		Models:       []string{"gpt-4o"},
		Breakers:     bs,
		Metrics:      metrics,
		MetricsToken: "secret-metrics-tok",
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	// Unauthorized /metrics without token
	rrNoTok := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rrNoTok, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusUnauthorized, rrNoTok.Code)

	// Send one chat request so request/overhead histograms are populated
	chatReq := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions",
		bytes.NewBufferString(`{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}`))
	chatRR := httptest.NewRecorder()
	srv.Handler().ServeHTTP(chatRR, chatReq)
	require.Equal(t, http.StatusOK, chatRR.Code)

	metrics.OnReloadSuccess(1)

	// Authorized /metrics
	mReq := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil)
	mReq.Header.Set("Authorization", "Bearer secret-metrics-tok")
	mRR := httptest.NewRecorder()
	srv.Handler().ServeHTTP(mRR, mReq)
	require.Equal(t, http.StatusOK, mRR.Code)

	body := mRR.Body.String()
	assert.Contains(t, body, "tachyon_requests_total")
	assert.Contains(t, body, "tachyon_gateway_overhead_seconds")
	assert.Contains(t, body, "tachyon_circuit_state")
	assert.Contains(t, body, "tachyon_config_reloads_total")
}

func TestGatewayOTelParentChildAndTraceparent(t *testing.T) {
	t.Parallel()

	var gotTraceparent atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceparent.Store(r.Header.Get("Traceparent"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"cmpl-1","object":"chat.completion","created":1700000000,"model":"up-m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
	}))
	defer up.Close()

	exp := tracetest.NewInMemoryExporter()
	tp := telemetry.NewTracerProviderWithExporter(exp, "tachyon", "test")
	defer func() { _ = tp.Shutdown(context.Background()) }()

	keyPlain := "tch-live-dddddddddddddddddddddddddddddddd"
	authenticator := auth.NewAuthenticator(nil, auth.Options{
		StaticKeys: []store.VirtualKey{{
			ID:            "k-otel",
			Name:          "otel",
			KeyPrefix:     auth.PrefixOf(keyPlain),
			KeyHash:       auth.HashKey(keyPlain),
			AllowedModels: []string{"gpt-4o"},
			RPMLimit:      100,
		}},
	})

	prov := provider.NewOpenAI(provider.OpenAIOptions{Name: "p1", BaseURL: up.URL, APIKey: "sk-test"})
	srv := NewServer(Deps{
		Router: &staticTestRouter{targets: map[string][]Target{
			"gpt-4o": {{Provider: prov, UpstreamModel: "up-m"}},
		}},
		Models:         []string{"gpt-4o"},
		Auth:           authenticator,
		Limiter:        &stubLimiter{rpmLimit: 100},
		Redactor:       privacy.NewRedactor(privacy.DefaultDetectors()),
		L1:             cache.NewL1(newMemCacheStore(), cache.Options{TTL: time.Minute}),
		TracerProvider: tp,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	const incomingTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const incomingTraceparent = "00-" + incomingTraceID + "-00f067aa0ba902b7-01"

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions",
		bytes.NewBufferString(`{"model":"gpt-4o","messages":[{"role":"user","content":"secret-prompt-do-not-trace"}]}`))
	req.Header.Set("Authorization", "Bearer "+keyPlain)
	req.Header.Set("Traceparent", incomingTraceparent)

	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Upstream must receive a traceparent sharing the incoming trace ID.
	tpHeader, _ := gotTraceparent.Load().(string)
	assert.True(t, strings.Contains(tpHeader, incomingTraceID), "upstream traceparent=%q missing traceID", tpHeader)

	spans := exp.GetSpans()
	names := make(map[string]bool)
	var sawUpstreamAttrs bool
	for _, sp := range spans {
		assert.Equal(t, incomingTraceID, sp.SpanContext.TraceID().String())
		names[sp.Name] = true
		for _, attr := range sp.Attributes {
			assert.NotContains(t, fmt.Sprint(attr.Value.AsInterface()), "secret-prompt-do-not-trace")
			if sp.Name == "upstream" && attr.Key == "provider" && attr.Value.AsString() == "p1" {
				sawUpstreamAttrs = true
			}
		}
	}
	for _, want := range []string{"POST", "auth", "limiter", "privacy", "cache", "upstream"} {
		assert.True(t, names[want], "missing span %q in %v", want, names)
	}
	assert.True(t, sawUpstreamAttrs)
}
