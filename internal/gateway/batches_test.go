package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
)

func TestBatchesCreatePollAndRedact(t *testing.T) {
	t.Parallel()

	authN, rawKey := newAuthForTest(t)
	fl := &fakeLimiter{}
	up := &anthropicIngressStubProvider{
		chatResp: &provider.ChatResponse{
			ID: "r1",
			Choices: []provider.Choice{{
				Message: provider.Message{Role: "assistant", Content: provider.NewTextContent("Hi [REDACTED_EMAIL_1]")},
			}},
			Usage: &provider.Usage{PromptTokens: 6, CompletionTokens: 4, TotalTokens: 10},
		},
	}

	s := NewServer(Deps{
		Logger:        discardLogger(),
		Auth:          authN,
		Limiter:       fl,
		Redactor:      privacy.NewRedactor(nil),
		EnableBatches: true,
		Router:        &testRouter{targets: map[string]Target{"gpt-4o": {Provider: up, UpstreamModel: "gpt-4o"}}},
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.batches.Shutdown(ctx)
	}()

	body := `{
		"endpoint":"/v1/chat/completions",
		"requests":[
			{"custom_id":"req-1","body":{"model":"gpt-4o","messages":[{"role":"user","content":"Email alice@example.com"}]}},
			{"custom_id":"req-2","body":{"model":"gpt-4o","messages":[{"role":"user","content":"Hello"}]}}
		]
	}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/batches", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("create status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var created BatchJob
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.RequestCounts.Total != 2 {
		t.Fatalf("unexpected batch response: %+v", created)
	}

	var polled BatchJob
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		prec := httptest.NewRecorder()
		preq := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/batches/"+created.ID, nil)
		preq.Header.Set("Authorization", "Bearer "+rawKey)
		s.Handler().ServeHTTP(prec, preq)
		if prec.Code != http.StatusOK {
			t.Fatalf("poll status = %d", prec.Code)
		}
		_ = json.Unmarshal(prec.Body.Bytes(), &polled)
		if polled.Status == "completed" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if polled.Status != "completed" || polled.RequestCounts.Completed != 2 || len(polled.Results) != 2 {
		t.Fatalf("batch did not complete: %+v", polled)
	}
	if polled.Results[0].Response.Choices[0].Message.Content.Text() != "Hi alice@example.com" {
		t.Fatalf("rehydration failed in batch: %q", polled.Results[0].Response.Choices[0].Message.Content.Text())
	}
	if fl.reserves.Load() != 2 || fl.reconcile.Load() != 2 {
		t.Fatalf("limiter reserves=%d reconcile=%d, want 2/2", fl.reserves.Load(), fl.reconcile.Load())
	}
}
