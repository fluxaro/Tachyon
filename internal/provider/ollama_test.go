package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestOllamaChatEmbedListModelsAndGolden(t *testing.T) {
	t.Parallel()

	var capturedChatBody []byte
	var gotAuth, gotCustom string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotCustom = r.Header.Get("X-Ollama-Key")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/chat":
			capturedChatBody, _ = io.ReadAll(r.Body)
			_, _ = io.WriteString(w, `{"model":"llama3.2","created_at":"2026-01-01T00:00:00Z","message":{"role":"assistant","content":"hi there"},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":3}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/embed":
			_, _ = io.WriteString(w, `{"model":"nomic-embed-text","embeddings":[[0.1,0.2],[0.3,0.4]],"prompt_eval_count":6}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/tags":
			_, _ = io.WriteString(w, `{"models":[{"name":"llama3.2:latest"},{"name":"nomic-embed-text:latest"}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	o := NewOllama(OllamaOptions{
		Name:    "local-ollama",
		BaseURL: srv.URL,
		Headers: map[string]string{"X-Ollama-Key": "custom"},
	})
	defer o.client.CloseIdleConnections()

	resp, err := o.Chat(context.Background(), &ChatRequest{
		Model:       "llama3.2",
		Messages:    []Message{{Role: "user", Content: NewTextContent("hi")}},
		Temperature: floatPtr(0.2),
		TopP:        floatPtr(0.9),
		MaxTokens:   intPtr(128),
		Stop:        json.RawMessage(`"END"`),
	})
	if err != nil {
		t.Fatalf("Chat failed: %v", err)
	}
	if gotAuth != "" {
		t.Errorf("expected no Authorization header by default, got %q", gotAuth)
	}
	if gotCustom != "custom" {
		t.Errorf("X-Ollama-Key = %q, want custom", gotCustom)
	}
	if resp.Choices[0].Message.Content.Text() != "hi there" {
		t.Errorf("content = %q, want hi there", resp.Choices[0].Message.Content.Text())
	}
	if resp.Usage == nil || resp.Usage.PromptTokens != 5 || resp.Usage.CompletionTokens != 3 || resp.Usage.TotalTokens != 8 {
		t.Errorf("unexpected usage: %+v", resp.Usage)
	}

	// Golden translation check.
	golden, err := os.ReadFile(filepath.Join("testdata", "ollama", "chat_request.golden.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(capturedChatBody, &gotMap); err != nil {
		t.Fatalf("unmarshal captured: %v", err)
	}
	if err := json.Unmarshal(golden, &wantMap); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	if !reflect.DeepEqual(gotMap, wantMap) {
		t.Fatalf("request translation mismatch:\ngot:  %s\nwant: %s", capturedChatBody, golden)
	}

	// Embed.
	emb, err := o.Embed(context.Background(), &EmbedRequest{
		Model: "nomic-embed-text",
		Input: []string{"a", "b"},
	})
	if err != nil {
		t.Fatalf("Embed failed: %v", err)
	}
	if len(emb.Data) != 2 || emb.Usage == nil || emb.Usage.PromptTokens != 6 {
		t.Fatalf("unexpected EmbedResponse: %+v", emb)
	}

	// ListModels.
	models, err := o.ListModels(context.Background())
	if err != nil {
		t.Fatalf("ListModels failed: %v", err)
	}
	wantModels := []string{"llama3.2:latest", "nomic-embed-text:latest"}
	if !reflect.DeepEqual(models, wantModels) {
		t.Fatalf("ListModels = %v, want %v", models, wantModels)
	}
}

func TestOllamaChatStreamSplitMidLineFixture(t *testing.T) {
	t.Parallel()

	fixture, err := os.ReadFile(filepath.Join("testdata", "ollama", "chat_stream.ndjson"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		flusher, _ := w.(http.Flusher)
		// Split mid-line across arbitrary 17-byte writes.
		for i := 0; i < len(fixture); i += 17 {
			end := i + 17
			if end > len(fixture) {
				end = len(fixture)
			}
			_, _ = w.Write(fixture[i:end])
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	o := NewOllama(OllamaOptions{Name: "ollama-stream", BaseURL: srv.URL})
	defer o.client.CloseIdleConnections()

	st, err := o.ChatStream(context.Background(), &ChatRequest{
		Model:    "llama3.2",
		Messages: []Message{{Role: "user", Content: NewTextContent("hi")}},
	})
	if err != nil {
		t.Fatalf("ChatStream failed: %v", err)
	}
	defer func() { _ = st.Close() }()

	var text strings.Builder
	var gotRole string
	var gotFinish *string
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv failed: %v", err)
		}
		if len(ch.Choices) > 0 {
			if gotRole == "" && ch.Choices[0].Delta.Role != "" {
				gotRole = ch.Choices[0].Delta.Role
			}
			text.WriteString(ch.Choices[0].Delta.Content)
			if ch.Choices[0].FinishReason != nil {
				gotFinish = ch.Choices[0].FinishReason
			}
		}
	}

	if gotRole != "assistant" {
		t.Errorf("first chunk role = %q, want assistant", gotRole)
	}
	if text.String() != "Hello world" {
		t.Errorf("text = %q, want 'Hello world'", text.String())
	}
	if gotFinish == nil || *gotFinish != "stop" {
		t.Errorf("finish_reason = %v, want stop", gotFinish)
	}
	if u := st.Usage(); u == nil || u.PromptTokens != 10 || u.CompletionTokens != 2 || u.TotalTokens != 12 {
		t.Errorf("usage = %+v, want 10/2/12", u)
	}
}

func TestOllamaDoneReasonMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   string
		want *string
	}{
		{"stop", strPtr("stop")},
		{"length", strPtr("length")},
		{"", nil},
		{"other", strPtr("other")},
	}
	for _, tc := range tests {
		got := mapOllamaDoneReason(tc.in)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("mapOllamaDoneReason(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestOllamaConnectionRefusedIsRetryable(t *testing.T) {
	t.Parallel()

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	o := NewOllama(OllamaOptions{
		Name:    "ollama-down",
		BaseURL: "http://" + addr,
	})
	defer o.client.CloseIdleConnections()

	_, err = o.Chat(context.Background(), &ChatRequest{
		Model:    "llama3.2",
		Messages: []Message{{Role: "user", Content: NewTextContent("hi")}},
	})
	if err == nil {
		t.Fatal("expected connection refused error")
	}
	if !IsRetryable(err) {
		t.Fatalf("expected connection refused to be retryable, got %v", err)
	}
}

func TestOllamaStreamTTFTTimeout(t *testing.T) {
	t.Parallel()

	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-block
	}))
	defer func() {
		close(block)
		srv.Close()
	}()

	o := NewOllama(OllamaOptions{
		Name:        "ollama-hang",
		BaseURL:     srv.URL,
		TTFTTimeout: 80 * time.Millisecond,
	})
	defer o.client.CloseIdleConnections()

	st, err := o.ChatStream(context.Background(), &ChatRequest{Model: "llama3.2"})
	if err != nil {
		t.Fatalf("ChatStream failed: %v", err)
	}
	defer func() { _ = st.Close() }()

	_, err = st.Recv()
	if !errors.Is(err, ErrTTFTTimeout) {
		t.Fatalf("err = %v, want ErrTTFTTimeout", err)
	}
	if !IsRetryable(err) {
		t.Fatalf("expected TTFT timeout to be retryable")
	}
}
