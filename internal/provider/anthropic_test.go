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
	"time"
)

func TestAnthropicRequestTranslationGolden(t *testing.T) {
	t.Parallel()

	var capturedBody []byte
	var gotKey, gotVer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		gotVer = r.Header.Get("anthropic-version")
		capturedBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_1","model":"claude-3-5-sonnet-20241022","role":"assistant","content":[{"type":"text","text":"sunny"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":2}}`)
	}))
	defer srv.Close()

	a := NewAnthropic(AnthropicOptions{
		Name:    "anthropic",
		BaseURL: srv.URL,
		APIKey:  "sk-ant-secret",
	})
	defer a.client.CloseIdleConnections()

	req := &ChatRequest{
		Model: "claude-3-5-sonnet-20241022",
		Messages: []Message{
			{Role: "system", Content: NewTextContent("sys1")},
			{Role: "system", Content: NewTextContent("sys2")},
			{Role: "user", Content: NewTextContent("look")},
			{
				Role: "user",
				Content: NewPartsContent(
					ContentPart{Type: "image_url", ImageURL: &ImageURL{URL: "data:image/png;base64,AQID"}},
					ContentPart{Type: "image_url", ImageURL: &ImageURL{URL: "https://example.com/cat.jpg"}},
				),
			},
			{
				Role: "assistant",
				ToolCalls: []ToolCall{{
					ID:       "call_1",
					Type:     "function",
					Function: FunctionCall{Name: "get_weather", Arguments: `{"city":"Paris"}`},
				}},
			},
			{Role: "tool", ToolCallID: "call_1", Content: NewTextContent("20C")},
		},
		Temperature: floatPtr(1.5), // clamped to 1.0
		Stop:        json.RawMessage(`"END"`),
		Tools:       json.RawMessage(`[{"type":"function","function":{"name":"get_weather","description":"Get weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}]`),
		ToolChoice:  json.RawMessage(`"required"`),
	}

	resp, err := a.Chat(context.Background(), req)
	if err != nil {
		t.Fatalf("Chat failed: %v", err)
	}
	if gotKey != "sk-ant-secret" || gotVer != "2023-06-01" {
		t.Fatalf("headers mismatch: key=%q ver=%q", gotKey, gotVer)
	}
	if resp.Choices[0].Message.Content.Text() != "sunny" {
		t.Fatalf("unexpected content: %q", resp.Choices[0].Message.Content.Text())
	}

	golden, err := os.ReadFile(filepath.Join("testdata", "anthropic", "request_system_tools_image.golden.json"))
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

func TestAnthropicStopReasonMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   string
		want *string
	}{
		{"end_turn", strPtr("stop")},
		{"stop_sequence", strPtr("stop")},
		{"max_tokens", strPtr("length")},
		{"tool_use", strPtr("tool_calls")},
		{"", nil},
	}
	for _, tc := range tests {
		got := mapAnthropicStopReason(tc.in)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("mapAnthropicStopReason(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestAnthropicStatusAndEmbedUnsupported(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status        int
		wantRetryable bool
	}{
		{529, true},
		{401, false},
		{403, false},
	}
	for _, tc := range tests {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, `{"error":{"type":"err","message":"msg"}}`)
			}))
			defer srv.Close()

			a := NewAnthropic(AnthropicOptions{Name: "ant", BaseURL: srv.URL, APIKey: "k"})
			defer a.client.CloseIdleConnections()

			_, err := a.Chat(context.Background(), &ChatRequest{
				Model:    "claude",
				Messages: []Message{{Role: "user", Content: NewTextContent("hi")}},
			})
			if IsRetryable(err) != tc.wantRetryable {
				t.Fatalf("status %d IsRetryable = %v, want %v", tc.status, IsRetryable(err), tc.wantRetryable)
			}
		})
	}

	a := NewAnthropic(AnthropicOptions{Name: "ant"})
	_, err := a.Embed(context.Background(), &EmbedRequest{Model: "m", Input: []string{"x"}})
	var pe *ProviderError
	if !errors.As(err, &pe) || pe.Retryable || pe.Status != http.StatusBadRequest {
		t.Fatalf("Embed error = %+v, want non-retryable 400 ProviderError", err)
	}
}

func TestAnthropicStreamsFromFixtures(t *testing.T) {
	t.Parallel()

	t.Run("text stream split mid-line", func(t *testing.T) {
		t.Parallel()
		fixture, err := os.ReadFile(filepath.Join("testdata", "anthropic", "stream_text.sse"))
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			for i := 0; i < len(fixture); i += 13 {
				end := min(i+13, len(fixture))
				_, _ = w.Write(fixture[i:end])
				if flusher != nil {
					flusher.Flush()
				}
			}
		}))
		defer srv.Close()

		a := NewAnthropic(AnthropicOptions{Name: "ant", BaseURL: srv.URL, APIKey: "k"})
		defer a.client.CloseIdleConnections()

		st, err := a.ChatStream(context.Background(), &ChatRequest{Model: "claude", Messages: []Message{{Role: "user", Content: NewTextContent("hi")}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		var text strings.Builder
		var gotRole, gotFinish string
		for {
			ch, err := st.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(ch.Choices) > 0 {
				if ch.Choices[0].Delta.Role != "" {
					gotRole = ch.Choices[0].Delta.Role
				}
				text.WriteString(ch.Choices[0].Delta.Content)
				if ch.Choices[0].FinishReason != nil {
					gotFinish = *ch.Choices[0].FinishReason
				}
			}
		}
		if gotRole != "assistant" || text.String() != "Hello world" || gotFinish != "stop" {
			t.Fatalf("role=%q text=%q finish=%q", gotRole, text.String(), gotFinish)
		}
		if u := st.Usage(); u == nil || u.PromptTokens != 12 || u.CompletionTokens != 5 || u.TotalTokens != 17 {
			t.Fatalf("usage = %+v", u)
		}
	})

	t.Run("tool call stream", func(t *testing.T) {
		t.Parallel()
		fixture, err := os.ReadFile(filepath.Join("testdata", "anthropic", "stream_tool_call.sse"))
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write(fixture)
		}))
		defer srv.Close()

		a := NewAnthropic(AnthropicOptions{Name: "ant", BaseURL: srv.URL, APIKey: "k"})
		defer a.client.CloseIdleConnections()

		st, err := a.ChatStream(context.Background(), &ChatRequest{Model: "claude", Messages: []Message{{Role: "user", Content: NewTextContent("hi")}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		var toolID, toolName, finish string
		var args strings.Builder
		for {
			ch, err := st.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(ch.Choices) > 0 {
				for _, tc := range ch.Choices[0].Delta.ToolCalls {
					if tc.ID != "" {
						toolID = tc.ID
					}
					if tc.Function.Name != "" {
						toolName = tc.Function.Name
					}
					args.WriteString(tc.Function.Arguments)
				}
				if ch.Choices[0].FinishReason != nil {
					finish = *ch.Choices[0].FinishReason
				}
			}
		}
		if toolID != "toolu_1" || toolName != "get_weather" || args.String() != `{"city":"Paris"}` || finish != "tool_calls" {
			t.Fatalf("toolID=%q name=%q args=%q finish=%q", toolID, toolName, args.String(), finish)
		}
	})

	t.Run("error event mid-stream", func(t *testing.T) {
		t.Parallel()
		fixture, err := os.ReadFile(filepath.Join("testdata", "anthropic", "stream_error.sse"))
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write(fixture)
		}))
		defer srv.Close()

		a := NewAnthropic(AnthropicOptions{Name: "ant", BaseURL: srv.URL, APIKey: "k"})
		defer a.client.CloseIdleConnections()

		st, err := a.ChatStream(context.Background(), &ChatRequest{Model: "claude", Messages: []Message{{Role: "user", Content: NewTextContent("hi")}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		var gotErr error
		for {
			_, err := st.Recv()
			if err != nil {
				gotErr = err
				break
			}
		}
		var pe *ProviderError
		if !errors.As(gotErr, &pe) || pe.Status != 529 || pe.Retryable {
			t.Fatalf("expected non-retryable (post-first-byte) 529 ProviderError, got %+v", gotErr)
		}
	})
}

func TestAnthropicStreamCancelAndTTFT(t *testing.T) {
	t.Parallel()

	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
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

	// TTFT timeout.
	a := NewAnthropic(AnthropicOptions{Name: "ant", BaseURL: srv.URL, TTFTTimeout: 80 * time.Millisecond})
	defer a.client.CloseIdleConnections()
	st, err := a.ChatStream(context.Background(), &ChatRequest{Model: "claude", Messages: []Message{{Role: "user", Content: NewTextContent("hi")}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.Recv()
	_ = st.Close()
	if !errors.Is(err, ErrTTFTTimeout) || !IsRetryable(err) {
		t.Fatalf("expected retryable ErrTTFTTimeout, got %v", err)
	}

	// Context cancel.
	a2 := NewAnthropic(AnthropicOptions{Name: "ant", BaseURL: srv.URL})
	defer a2.client.CloseIdleConnections()
	ctx, cancel := context.WithCancel(context.Background())
	st2, err := a2.ChatStream(ctx, &ChatRequest{Model: "claude", Messages: []Message{{Role: "user", Content: NewTextContent("hi")}}})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err = st2.Recv()
	_ = st2.Close()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func FuzzAnthropicDecodeEvent(f *testing.F) {
	f.Add("message_start", []byte(`{"message":{"id":"m1","model":"claude","usage":{"input_tokens":1}}}`))
	f.Add("content_block_delta", []byte(`{"index":0,"delta":{"type":"text_delta","text":"hi"}}`))
	f.Add("error", []byte(`{"error":{"type":"overloaded_error","message":"busy"}}`))
	f.Add("ping", []byte(`{}`))

	f.Fuzz(func(_ *testing.T, name string, data []byte) {
		s := &anthropicStream{
			provider:    "fuzz",
			blockToTool: make(map[int]int),
		}
		_, _, _ = s.decodeEvent(name, data)
	})
}
