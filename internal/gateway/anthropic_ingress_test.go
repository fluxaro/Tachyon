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
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

type localSliceStream struct {
	chunks []*provider.Chunk
	idx    int
	usage  *provider.Usage
}

func (s *localSliceStream) Recv() (*provider.Chunk, error) {
	if s.idx >= len(s.chunks) {
		return nil, io.EOF
	}
	ch := s.chunks[s.idx]
	s.idx++
	return ch, nil
}
func (s *localSliceStream) Usage() *provider.Usage { return s.usage }
func (s *localSliceStream) Close() error           { return nil }

type anthropicIngressStubProvider struct {
	gotChatReqs  []*provider.ChatRequest
	chatResp     *provider.ChatResponse
	streamChunks []*provider.Chunk
	streamUsage  *provider.Usage
}

func (p *anthropicIngressStubProvider) Name() string { return "stub" }
func (p *anthropicIngressStubProvider) Chat(_ context.Context, req *provider.ChatRequest) (*provider.ChatResponse, error) {
	p.gotChatReqs = append(p.gotChatReqs, req)
	return p.chatResp, nil
}
func (p *anthropicIngressStubProvider) ChatStream(_ context.Context, req *provider.ChatRequest) (provider.Stream, error) {
	p.gotChatReqs = append(p.gotChatReqs, req)
	return &localSliceStream{chunks: p.streamChunks, usage: p.streamUsage}, nil
}
func (p *anthropicIngressStubProvider) Embed(context.Context, *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	return nil, nil
}

func TestAnthropicIngressNonStreamAuthRedactionAndTools(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)
	fl := &fakeLimiter{}
	frToolCalls := "tool_calls"
	up := &anthropicIngressStubProvider{
		chatResp: &provider.ChatResponse{
			ID: "resp_1",
			Choices: []provider.Choice{{
				Message: provider.Message{
					Role:    "assistant",
					Content: provider.NewTextContent("Contact [REDACTED_EMAIL_1]"),
					ToolCalls: []provider.ToolCall{{
						ID:   "call_1",
						Type: "function",
						Function: provider.FunctionCall{
							Name:      "get_weather",
							Arguments: `{"city":"NYC"}`,
						},
					}},
				},
				FinishReason: &frToolCalls,
			}},
			Usage: &provider.Usage{PromptTokens: 15, CompletionTokens: 8, TotalTokens: 23},
		},
	}

	s := NewServer(Deps{
		Logger:   discardLogger(),
		Auth:     authN,
		Limiter:  fl,
		Redactor: privacy.NewRedactor(nil),
		Router:   &testRouter{targets: map[string]Target{"claude-sonnet": {Provider: up, UpstreamModel: "claude-3-5-sonnet"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	body := `{
		"model":"claude-sonnet",
		"max_tokens":256,
		"system":"Be concise",
		"messages":[{"role":"user","content":"Email alice@example.com"}],
		"tools":[{"name":"get_weather","description":"Get weather","input_schema":{"type":"object"}}]
	}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set("x-api-key", rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if len(up.gotChatReqs) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(up.gotChatReqs))
	}
	sent := up.gotChatReqs[0]
	if sent.Messages[0].Role != "system" || sent.Messages[0].Content.Text() != "Be concise" {
		t.Fatalf("system message not translated: %+v", sent.Messages[0])
	}
	if strings.Contains(sent.Messages[1].Content.Text(), "alice@example.com") {
		t.Fatalf("PII leaked upstream: %q", sent.Messages[1].Content.Text())
	}

	var resp anthropicIngressResp
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Type != "message" || resp.StopReason != "tool_use" || resp.Model != "claude-sonnet" {
		t.Fatalf("unexpected response metadata: %+v", resp)
	}
	if len(resp.Content) != 2 || resp.Content[0].Text != "Contact alice@example.com" || resp.Content[1].Type != "tool_use" {
		t.Fatalf("unexpected content (or rehydration failed): %+v", resp.Content)
	}
	if fl.reserves.Load() != 1 || fl.reconcile.Load() != 1 {
		t.Fatalf("limiter reserves=%d reconcile=%d, want 1/1", fl.reserves.Load(), fl.reconcile.Load())
	}
}

func TestAnthropicIngressStreamAndLimiterDenial(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)
	frStop := "stop"
	up := &anthropicIngressStubProvider{
		streamChunks: []*provider.Chunk{
			{ID: "c1", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "Hello "}}}},
			{ID: "c1", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "world"}, FinishReason: &frStop}}},
		},
		streamUsage: &provider.Usage{PromptTokens: 5, CompletionTokens: 2, TotalTokens: 7},
	}

	s := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: &fakeLimiter{},
		Router:  &testRouter{targets: map[string]Target{"claude-sonnet": {Provider: up, UpstreamModel: "claude-3-5-sonnet"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("x-api-key", rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", rec.Code)
	}
	out := rec.Body.String()
	for _, ev := range []string{"event: message_start", "event: content_block_start", "event: content_block_delta", "event: content_block_stop", "event: message_delta", "event: message_stop"} {
		if !strings.Contains(out, ev) {
			t.Fatalf("missing SSE event %q in:\n%s", ev, out)
		}
	}

	// Limiter denial -> 429.
	flDeny := &fakeLimiter{
		reserveFn: func(context.Context, auth.Principal, int, int64) (limiter.Reservation, *limiter.Denial, error) {
			return limiter.Reservation{}, &limiter.Denial{Reason: "rpm", Code: "rate_limit_exceeded", Message: "rpm"}, nil
		},
	}
	sDeny := NewServer(Deps{
		Logger:  discardLogger(),
		Auth:    authN,
		Limiter: flDeny,
		Router:  &testRouter{targets: map[string]Target{"claude-sonnet": {Provider: up, UpstreamModel: "claude-3-5-sonnet"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("x-api-key", rawKey)
	sDeny.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("denial status = %d, want 429", rec.Code)
	}
}

func TestAuditModeStoresRedactedPromptAndResponse(t *testing.T) {
	t.Parallel()

	raw, prefix, hash, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	authN := auth.NewAuthenticator(nil, auth.Options{
		Logger: discardLogger(),
		StaticKeys: []store.VirtualKey{{
			ID:            "vk-audit",
			Name:          "audit",
			KeyPrefix:     prefix,
			KeyHash:       hash,
			AllowedModels: []string{"*"},
			AuditEnabled:  true,
		}},
	})
	tel := &stubTelemetry{}
	up := &anthropicIngressStubProvider{
		chatResp: &provider.ChatResponse{
			ID: "r1",
			Choices: []provider.Choice{{
				Message: provider.Message{Role: "assistant", Content: provider.NewTextContent("Reply to [REDACTED_EMAIL_1]")},
			}},
			Usage: &provider.Usage{PromptTokens: 4, CompletionTokens: 3, TotalTokens: 7},
		},
	}

	s := NewServer(Deps{
		Logger:    discardLogger(),
		Auth:      authN,
		Redactor:  privacy.NewRedactor(nil),
		Telemetry: tel,
		Router:    &testRouter{targets: map[string]Target{"gpt-4o": {Provider: up, UpstreamModel: "gpt-4o"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"Email alice@example.com"}]}`))
	req.Header.Set("Authorization", "Bearer "+raw)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	evs := tel.snapshot()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	if len(evs[0].AuditPrompt) == 0 || len(evs[0].AuditResponse) == 0 {
		t.Fatalf("expected AuditPrompt and AuditResponse to be populated")
	}
	if strings.Contains(string(evs[0].AuditPrompt), "alice@example.com") || strings.Contains(string(evs[0].AuditResponse), "alice@example.com") {
		t.Fatalf("unredacted PII stored in audit fields: prompt=%s resp=%s", evs[0].AuditPrompt, evs[0].AuditResponse)
	}
}
