//go:build integration

package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
)

func TestPipelineWithRealRedisLimiterIntegration(t *testing.T) {
	ctx := context.Background()
	ctr, err := tcredis.Run(ctx, "redis:7")
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(ctr) })

	ep, err := ctr.Endpoint(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: ep})
	t.Cleanup(func() { _ = rdb.Close() })

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`)
	}))
	defer upstream.Close()

	rawKey, prefix, hash, _ := auth.GenerateKey()
	authN := auth.NewAuthenticator(nil, auth.Options{
		Logger: discardLogger(),
		StaticKeys: []store.VirtualKey{{
			ID:             "int-vk-1",
			KeyPrefix:      prefix,
			KeyHash:        hash,
			AllowedModels:  []string{"*"},
			RPMLimit:       1, // allow 1 request per minute
			BudgetMicroUSD: 1_000_000,
		}},
	})

	lim := limiter.New(rdb, limiter.Options{Logger: discardLogger()})
	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "openai", BaseURL: upstream.URL})

	s := NewServer(Deps{
		Logger:   discardLogger(),
		Auth:     authN,
		Limiter:  lim,
		Redactor: privacy.NewRedactor(nil),
		Router: &testRouter{targets: map[string]Target{
			"gpt-4o": {
				Provider:      p,
				UpstreamModel: "gpt-4o",
				Prices:        router.Prices{InputMicroUSD: 1_000_000, OutputMicroUSD: 2_000_000},
			},
		}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	// Request 1 succeeds.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("req 1 = %d, body=%s", rec.Code, rec.Body.String())
	}

	// Request 2 hits RPM=1 -> 429.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("req 2 = %d, want 429", rec.Code)
	}
}
