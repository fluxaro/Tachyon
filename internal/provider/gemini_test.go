package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestGeminiRequestTranslationGoldenAndKeyNotInURL(t *testing.T) {
	t.Parallel()

	const apiKey = "AIzaSySecretKey123"
	var capturedBody []byte
	var capturedURL, gotKeyHdr string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedURL = r.URL.String()
		gotKeyHdr = r.Header.Get("x-goog-api-key")
		capturedBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"get_weather","args":{"city":"London"}}}]},"finishReason":"STOP"}],
			"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":4,"totalTokenCount":14}
		}`)
	}))
	defer srv.Close()

	g := NewGemini(GeminiOptions{
		Name:    "gemini",
		BaseURL: srv.URL,
		APIKey:  apiKey,
	})
	defer g.client.CloseIdleConnections()

	req := &ChatRequest{
		Model: "gemini-2.0-flash",
		Messages: []Message{
			{Role: "system", Content: NewTextContent("be concise")},
			{
				Role: "user",
				Content: NewPartsContent(
					ContentPart{Type: "text", Text: "look"},
					ContentPart{Type: "image_url", ImageURL: &ImageURL{URL: "data:image/png;base64,AQID"}},
				),
			},
			{
				Role: "assistant",
				ToolCalls: []ToolCall{{
					ID:       "call_0",
					Type:     "function",
					Function: FunctionCall{Name: "get_weather", Arguments: `{"city":"Paris"}`},
				}},
			},
			{Role: "tool", ToolCallID: "call_0", Content: NewTextContent(`{"temp":"20C"}`)},
		},
		Temperature:    floatPtr(0.3),
		TopP:           floatPtr(0.9),
		MaxTokens:      intPtr(256),
		Stop:           json.RawMessage(`"END"`),
		ResponseFormat: json.RawMessage(`{"type":"json_object"}`),
		Tools:          json.RawMessage(`[{"type":"function","function":{"name":"get_weather","description":"Get weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}]`),
	}

	resp, err := g.Chat(context.Background(), req)
	if err != nil {
		t.Fatalf("Chat failed: %v", err)
	}
	if strings.Contains(capturedURL, apiKey) {
		t.Fatalf("API key leaked in URL: %s", capturedURL)
	}
	if gotKeyHdr != apiKey {
		t.Fatalf("x-goog-api-key = %q, want %q", gotKeyHdr, apiKey)
	}
	if len(resp.Choices[0].Message.ToolCalls) != 1 || resp.Choices[0].Message.ToolCalls[0].ID != "call_0" {
		t.Fatalf("unexpected tool calls: %+v", resp.Choices[0].Message.ToolCalls)
	}

	golden, err := os.ReadFile(filepath.Join("testdata", "gemini", "request_tools_image.golden.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(capturedBody, &gotMap); err != nil {
		t.Fatalf("unmarshal captured: %v", err)
	}
	if err := json.Unmarshal(golden, &wantMap); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	if !reflect.DeepEqual(gotMap, wantMap) {
		t.Fatalf("request translation mismatch:\ngot:  %s\nwant: %s", capturedBody, golden)
	}
}

func TestGeminiFinishReasonTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   string
		want *string
	}{
		{"STOP", strPtr("stop")},
		{"MAX_TOKENS", strPtr("length")},
		{"SAFETY", strPtr("content_filter")},
		{"RECITATION", strPtr("content_filter")},
		{"BLOCKLIST", strPtr("content_filter")},
		{"", nil},
	}
	for _, tc := range tests {
		got := mapGeminiFinishReason(tc.in)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("mapGeminiFinishReason(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestGeminiBlockedPromptAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("blocked prompt non-stream", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"promptFeedback":{"blockReason":"SAFETY"}}`)
		}))
		defer srv.Close()

		g := NewGemini(GeminiOptions{Name: "gem", BaseURL: srv.URL, APIKey: "k"})
		defer g.client.CloseIdleConnections()

		_, err := g.Chat(context.Background(), &ChatRequest{
			Model:    "gemini-2.0-flash",
			Messages: []Message{{Role: "user", Content: NewTextContent("bad")}},
		})
		var pe *ProviderError
		if !errors.As(err, &pe) || pe.Retryable || pe.Status != http.StatusBadRequest || !strings.Contains(pe.Error(), "content_filter") {
			t.Fatalf("unexpected error: %+v", err)
		}
	})

	t.Run("blocked prompt stream", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"promptFeedback\":{\"blockReason\":\"SAFETY\"}}\n\n")
		}))
		defer srv.Close()

		g := NewGemini(GeminiOptions{Name: "gem", BaseURL: srv.URL, APIKey: "k"})
		defer g.client.CloseIdleConnections()

		st, err := g.ChatStream(context.Background(), &ChatRequest{
			Model:    "gemini-2.0-flash",
			Messages: []Message{{Role: "user", Content: NewTextContent("bad")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		_, err = st.Recv()
		var pe *ProviderError
		if !errors.As(err, &pe) || pe.Retryable || pe.Status != http.StatusBadRequest {
			t.Fatalf("unexpected stream block error: %+v", err)
		}
	})

	t.Run("google error statuses", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			code          int
			googleStatus  string
			wantRetryable bool
		}{
			{429, "RESOURCE_EXHAUSTED", true},
			{503, "UNAVAILABLE", true},
			{400, "INVALID_ARGUMENT", false},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = io.WriteString(w, `{"error":{"code":`+http.StatusText(tc.code)+`,"status":"`+tc.googleStatus+`","message":"err"}}`)
			}))
			g := NewGemini(GeminiOptions{Name: "gem", BaseURL: srv.URL, APIKey: "k"})
			_, err := g.Chat(context.Background(), &ChatRequest{
				Model:    "gemini-2.0-flash",
				Messages: []Message{{Role: "user", Content: NewTextContent("hi")}},
			})
			g.client.CloseIdleConnections()
			srv.Close()
			if IsRetryable(err) != tc.wantRetryable {
				t.Errorf("code=%d status=%s IsRetryable=%v, want %v", tc.code, tc.googleStatus, IsRetryable(err), tc.wantRetryable)
			}
		}
	})
}

func TestGeminiStreamSplitChunksAndEmbed(t *testing.T) {
	t.Parallel()

	ssePayload := "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n" +
		"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":4,\"candidatesTokenCount\":2,\"totalTokenCount\":6}}\n\n"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, ":batchEmbedContents") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"embeddings":[{"values":[0.1,0.2]},{"values":[0.3,0.4]}]}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for i := 0; i < len(ssePayload); i += 11 {
			end := min(i+11, len(ssePayload))
			_, _ = w.Write([]byte(ssePayload[i:end]))
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	g := NewGemini(GeminiOptions{Name: "gem", BaseURL: srv.URL, APIKey: "k"})
	defer g.client.CloseIdleConnections()

	st, err := g.ChatStream(context.Background(), &ChatRequest{
		Model:    "gemini-2.0-flash",
		Messages: []Message{{Role: "user", Content: NewTextContent("hi")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	var text strings.Builder
	var finish string
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(ch.Choices) > 0 {
			text.WriteString(ch.Choices[0].Delta.Content)
			if ch.Choices[0].FinishReason != nil {
				finish = *ch.Choices[0].FinishReason
			}
		}
	}
	if text.String() != "Hello" || finish != "stop" {
		t.Fatalf("text=%q finish=%q, want Hello/stop", text.String(), finish)
	}
	if u := st.Usage(); u == nil || u.TotalTokens != 6 {
		t.Fatalf("usage = %+v, want TotalTokens=6", u)
	}

	emb, err := g.Embed(context.Background(), &EmbedRequest{
		Model: "text-embedding-004",
		Input: []string{"a", "b"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(emb.Data) != 2 || len(emb.Data[0].Embedding) != 2 {
		t.Fatalf("unexpected EmbedResponse: %+v", emb)
	}
}

func FuzzGeminiDecodePayload(f *testing.F) {
	f.Add([]byte(`{"candidates":[{"content":{"parts":[{"text":"hi"}]},"finishReason":"STOP"}]}`))
	f.Add([]byte(`{"promptFeedback":{"blockReason":"SAFETY"}}`))
	f.Add([]byte(`{}`))

	f.Fuzz(func(_ *testing.T, data []byte) {
		s := &geminiStream{provider: "fuzz", model: "gemini"}
		_, _ = s.decodePayload(data)
	})
}
