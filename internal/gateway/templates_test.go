package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

type stubTemplateResolver struct {
	tpls map[string]*store.PromptTemplate
}

func (s *stubTemplateResolver) GetTemplate(_ context.Context, name string, version int) (*store.PromptTemplate, error) {
	if t, ok := s.tpls[name]; ok && (version <= 0 || t.Version == version) {
		return t, nil
	}
	return nil, store.ErrNotFound
}

func TestPromptTemplateInjectionAndVariableSubstitution(t *testing.T) {
	t.Parallel()

	up := &anthropicIngressStubProvider{
		chatResp: &provider.ChatResponse{
			ID:      "r1",
			Choices: []provider.Choice{{Message: provider.Message{Role: "assistant", Content: provider.NewTextContent("ok")}}},
		},
	}
	s := NewServer(Deps{
		Logger: discardLogger(),
		Templates: &stubTemplateResolver{
			tpls: map[string]*store.PromptTemplate{
				"support": {ID: "1", Name: "support", Version: 2, SystemPrompt: "You help {{product}} users in {{lang}}."},
			},
		},
		Router: &testRouter{targets: map[string]Target{"gpt-4o": {Provider: up, UpstreamModel: "gpt-4o"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	body := `{"model":"gpt-4o","template":{"id":"support","version":2,"variables":{"product":"Tachyon","lang":"English"}},"messages":[{"role":"user","content":"Help"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	sent := up.gotChatReqs[0]
	if sent.Messages[0].Role != "system" || sent.Messages[0].Content.Text() != "You help Tachyon users in English." {
		t.Fatalf("unexpected injected system prompt: %+v", sent.Messages[0])
	}
	if _, exists := sent.Extra["template"]; exists {
		t.Fatalf("template field leaked to upstream Extra")
	}
}
