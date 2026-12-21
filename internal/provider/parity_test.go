package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProviderParityVisionAndResponseFormat(t *testing.T) {
	t.Parallel()

	req := &ChatRequest{
		Model: "test-model",
		Messages: []Message{{
			Role: "user",
			Content: NewPartsContent(
				ContentPart{Type: "text", Text: "Describe this image in JSON"},
				ContentPart{Type: "image_url", ImageURL: &ImageURL{URL: "data:image/png;base64,iVBORw0KGgo="}},
			),
		}},
		ResponseFormat: json.RawMessage(`{"type":"json_object"}`),
	}

	// 1. OpenAI
	var oaiBody map[string]any
	oaiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&oaiBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"1","choices":[{"message":{"role":"assistant","content":"{\"ok\":true}"}}]}`)
	}))
	defer oaiSrv.Close()
	oai := NewOpenAI(OpenAIOptions{Name: "openai", BaseURL: oaiSrv.URL})
	if _, err := oai.Chat(context.Background(), req); err != nil {
		t.Fatalf("openai Chat: %v", err)
	}
	if oaiBody["response_format"] == nil {
		t.Fatalf("openai missing response_format")
	}

	// 2. Anthropic
	var antBody anthropicRequest
	antSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&antBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"{\"ok\":true}"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)
	}))
	defer antSrv.Close()
	ant := NewAnthropic(AnthropicOptions{Name: "anthropic", BaseURL: antSrv.URL, APIKey: "k"})
	if _, err := ant.Chat(context.Background(), req); err != nil {
		t.Fatalf("anthropic Chat: %v", err)
	}
	if len(antBody.Messages) != 1 || len(antBody.Messages[0].Content) != 2 || antBody.Messages[0].Content[1].Type != "image" {
		t.Fatalf("anthropic did not translate vision image part: %+v", antBody.Messages)
	}

	// 3. Gemini
	var gemBody map[string]any
	gemSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gemBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"{\"ok\":true}"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":3,"totalTokenCount":8}}`)
	}))
	defer gemSrv.Close()
	gem := NewGemini(GeminiOptions{Name: "gemini", BaseURL: gemSrv.URL, APIKey: "k"})
	if _, err := gem.Chat(context.Background(), req); err != nil {
		t.Fatalf("gemini Chat: %v", err)
	}
	if gemBody["generationConfig"] == nil {
		t.Fatalf("gemini missing generationConfig for response_format")
	}
}

func TestProviderParityParallelStreamingToolCalls(t *testing.T) {
	t.Parallel()

	// Anthropic parallel tool_use streaming
	antSSE := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"m1","usage":{"input_tokens":10}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"fn_a"}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"a\":1}"}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"t2","name":"fn_b"}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"b\":2}"}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")

	antSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, antSSE)
	}))
	defer antSrv.Close()

	ant := NewAnthropic(AnthropicOptions{Name: "anthropic", BaseURL: antSrv.URL, APIKey: "k"})
	st, err := ant.ChatStream(context.Background(), &ChatRequest{
		Model:    "claude-3-5-sonnet",
		Messages: []Message{{Role: "user", Content: NewTextContent("call both")}},
		Stream:   true,
	})
	if err != nil {
		t.Fatalf("anthropic ChatStream: %v", err)
	}
	defer func() { _ = st.Close() }()

	var seenIDs []string
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		for _, c := range ch.Choices {
			for _, tc := range c.Delta.ToolCalls {
				if tc.ID != "" {
					seenIDs = append(seenIDs, tc.ID)
				}
			}
		}
	}
	if len(seenIDs) != 2 || seenIDs[0] != "t1" || seenIDs[1] != "t2" {
		t.Fatalf("expected parallel tool call IDs [t1 t2], got %v", seenIDs)
	}
}
