package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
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
