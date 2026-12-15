package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

func TestGatewayAuthMiddlewareAndSystemPromptInjection(t *testing.T) {
	t.Parallel()

	rawKey, prefix, hash, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}

	var gotMessages []provider.Message
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req provider.ChatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		gotMessages = req.Messages
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer upstream.Close()

	authN := auth.NewAuthenticator(nil, auth.Options{
		Logger: discardLogger(),
		StaticKeys: []store.VirtualKey{{
			ID:            "k1",
			Name:          "dev",
			KeyPrefix:     prefix,
			KeyHash:       hash,
			AllowedModels: []string{"gpt-*"},
			SystemPrompt:  "injected-system",
		}},
	})

	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "openai", BaseURL: upstream.URL})
	s := NewServer(Deps{
		Logger: discardLogger(),
		Router: &testRouter{targets: map[string]Target{
			"gpt-4o":   {Provider: p, UpstreamModel: "gpt-4o"},
			"claude-3": {Provider: p, UpstreamModel: "claude-3"},
		}},
		Models: []string{"gpt-4o", "claude-3"},
		Auth:   authN,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	// /healthz excluded from auth.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", nil)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz without auth = %d, want 200", rec.Code)
	}

	// Missing Authorization -> 401.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing key = %d, want 401", rec.Code)
	}

	// Disallowed model -> 403.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"claude-3","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed model = %d, want 403", rec.Code)
	}

	// Allowed model -> 200 with injected system prompt first.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"system","content":"client-sys"},{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("allowed model = %d, body=%s", rec.Code, rec.Body.String())
	}
	if len(gotMessages) != 3 || gotMessages[0].Content.Text() != "injected-system" || gotMessages[1].Content.Text() != "client-sys" {
		t.Fatalf("unexpected upstream messages: %+v", gotMessages)
	}
}
