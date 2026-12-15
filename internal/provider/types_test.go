package provider

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func floatPtr(v float64) *float64 { return &v }
func intPtr(v int) *int           { return &v }
func strPtr(v string) *string     { return &v }

func TestChatRequestRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		input     string
		checkFunc func(t *testing.T, req ChatRequest, out map[string]any)
	}{
		{
			name: "preserves unknown fields and typed fields",
			input: `{
				"model": "gpt-4o",
				"messages": [{"role": "user", "content": "hello"}],
				"stream": true,
				"stream_options": {"include_usage": true},
				"temperature": 0.7,
				"top_p": 0.9,
				"max_tokens": 256,
				"stop": ["END"],
				"user": "u-1",
				"n": 2,
				"seed": 42,
				"logprobs": true,
				"custom_nested": {"a": [1, 2]}
			}`,
			checkFunc: func(t *testing.T, req ChatRequest, out map[string]any) {
				t.Helper()
				if req.Model != "gpt-4o" {
					t.Fatalf("model = %q, want gpt-4o", req.Model)
				}
				if req.Temperature == nil || *req.Temperature != 0.7 {
					t.Fatalf("temperature = %v, want 0.7", req.Temperature)
				}
				if req.StreamOptions == nil || !req.StreamOptions.IncludeUsage {
					t.Fatalf("stream_options = %+v, want IncludeUsage=true", req.StreamOptions)
				}
				if len(req.Extra) != 3 {
					t.Fatalf("len(Extra) = %d, want 3", len(req.Extra))
				}
				if out["seed"] != float64(42) {
					t.Fatalf("seed = %v, want 42", out["seed"])
				}
				if out["logprobs"] != true {
					t.Fatalf("logprobs = %v, want true", out["logprobs"])
				}
				if _, ok := out["custom_nested"].(map[string]any); !ok {
					t.Fatalf("custom_nested missing or wrong type: %T", out["custom_nested"])
				}
			},
		},
		{
			name: "temperature zero vs unset",
			input: `{
				"model": "gpt-4o-mini",
				"messages": [{"role": "user", "content": "hi"}],
				"temperature": 0
			}`,
			checkFunc: func(t *testing.T, req ChatRequest, out map[string]any) {
				t.Helper()
				if req.Temperature == nil || *req.Temperature != 0 {
					t.Fatalf("temperature = %v, want *0", req.Temperature)
				}
				if req.TopP != nil {
					t.Fatalf("top_p = %v, want nil", req.TopP)
				}
				if req.MaxTokens != nil {
					t.Fatalf("max_tokens = %v, want nil", req.MaxTokens)
				}
				if _, ok := out["temperature"]; !ok {
					t.Fatalf("temperature 0 must be marshaled")
				}
				if _, ok := out["top_p"]; ok {
					t.Fatalf("unset top_p must be omitted")
				}
			},
		},
		{
			name: "temperature unset omitted on marshal",
			input: `{
				"model": "gpt-4o-mini",
				"messages": [{"role": "user", "content": "hi"}]
			}`,
			checkFunc: func(t *testing.T, req ChatRequest, out map[string]any) {
				t.Helper()
				if req.Temperature != nil {
					t.Fatalf("temperature = %v, want nil", req.Temperature)
				}
				if _, ok := out["temperature"]; ok {
					t.Fatalf("unset temperature must be omitted")
				}
				if len(req.Extra) != 0 {
					t.Fatalf("expected empty Extra, got %v", req.Extra)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var req ChatRequest
			if err := json.Unmarshal([]byte(tc.input), &req); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			marshaled, err := json.Marshal(req)
			if err != nil {
				t.Fatalf("marshal failed: %v", err)
			}
			var out map[string]any
			if err := json.Unmarshal(marshaled, &out); err != nil {
				t.Fatalf("re-unmarshal failed: %v", err)
			}
			tc.checkFunc(t, req, out)
		})
	}
}

func TestContentMarshalUnmarshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		wantText string
		wantPart bool
		wantErr  bool
	}{
		{
			name:     "string content",
			input:    `"hello world"`,
			wantText: "hello world",
			wantPart: false,
		},
		{
			name:     "parts content with text and image",
			input:    `[{"type":"text","text":"look: "},{"type":"image_url","image_url":{"url":"https://example.com/a.png","detail":"high"}},{"type":"text","text":"what is this?"}]`,
			wantText: "look: what is this?",
			wantPart: true,
		},
		{
			name:     "null content",
			input:    `null`,
			wantText: "",
			wantPart: false,
		},
		{
			name:    "invalid object content",
			input:   `{"text":"bad"}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var c Content
			err := json.Unmarshal([]byte(tc.input), &c)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := c.Text(); got != tc.wantText {
				t.Fatalf("Text() = %q, want %q", got, tc.wantText)
			}
			if got := c.IsParts(); got != tc.wantPart {
				t.Fatalf("IsParts() = %v, want %v", got, tc.wantPart)
			}

			out, err := json.Marshal(c)
			if err != nil {
				t.Fatalf("marshal failed: %v", err)
			}
			var c2 Content
			if err := json.Unmarshal(out, &c2); err != nil {
				t.Fatalf("re-unmarshal failed: %v", err)
			}
			if !reflect.DeepEqual(c, c2) {
				t.Fatalf("round-trip mismatch: got %+v, want %+v", c2, c)
			}
		})
	}
}

func TestChunkIsEmpty(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		chunk *Chunk
		want  bool
	}{
		{name: "nil chunk", chunk: nil, want: true},
		{name: "empty struct", chunk: &Chunk{}, want: true},
		{
			name: "empty delta",
			chunk: &Chunk{
				Choices: []ChunkChoice{{Index: 0, Delta: Delta{}}},
			},
			want: true,
		},
		{
			name: "with content",
			chunk: &Chunk{
				Choices: []ChunkChoice{{Index: 0, Delta: Delta{Content: "hi"}}},
			},
			want: false,
		},
		{
			name: "with role",
			chunk: &Chunk{
				Choices: []ChunkChoice{{Index: 0, Delta: Delta{Role: "assistant"}}},
			},
			want: false,
		},
		{
			name: "with tool calls",
			chunk: &Chunk{
				Choices: []ChunkChoice{{
					Index: 0,
					Delta: Delta{ToolCalls: []ToolCall{{ID: "call_1", Type: "function"}}},
				}},
			},
			want: false,
		},
		{
			name: "with finish reason",
			chunk: &Chunk{
				Choices: []ChunkChoice{{Index: 0, FinishReason: strPtr("stop")}},
			},
			want: false,
		},
		{
			name:  "with usage only",
			chunk: &Chunk{Usage: &Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15}},
			want:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.chunk.IsEmpty(); got != tc.want {
				t.Fatalf("IsEmpty() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestEmbedRequestRoundTrip(t *testing.T) {
	t.Parallel()

	input := `{"model":"text-embedding-3-small","input":["hello","world"],"encoding_format":"float"}`
	var req EmbedRequest
	if err := json.Unmarshal([]byte(input), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if req.Model != "text-embedding-3-small" || len(req.Input) != 2 {
		t.Fatalf("unexpected decoded request: %+v", req)
	}
	if string(req.Extra["encoding_format"]) != `"float"` {
		t.Fatalf("Extra[encoding_format] = %s, want \"float\"", req.Extra["encoding_format"])
	}
	out, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("re-unmarshal: %v", err)
	}
	if m["encoding_format"] != "float" {
		t.Fatalf("encoding_format = %v, want float", m["encoding_format"])
	}
}

func TestClassifyStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status int
		want   bool
	}{
		{429, true},
		{500, true},
		{502, true},
		{503, true},
		{504, true},
		{200, false},
		{400, false},
		{401, false},
		{403, false},
		{404, false},
		{422, false},
		{501, false},
		{0, false},
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("status_%d", tc.status), func(t *testing.T) {
			t.Parallel()
			if got := ClassifyStatus(tc.status); got != tc.want {
				t.Fatalf("ClassifyStatus(%d) = %v, want %v", tc.status, got, tc.want)
			}
		})
	}
}

func TestProviderErrorWrapping(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("rate limited")
	pe := &ProviderError{
		Provider:  "openai",
		Status:    429,
		Retryable: ClassifyStatus(429),
		Err:       sentinel,
	}
	wrapped := fmt.Errorf("gateway call: %w", pe)

	if !IsRetryable(wrapped) {
		t.Fatalf("expected IsRetryable(wrapped) to be true")
	}
	var extracted *ProviderError
	if !errors.As(wrapped, &extracted) {
		t.Fatalf("expected errors.As to extract *ProviderError")
	}
	if extracted.Provider != "openai" || extracted.Status != 429 {
		t.Fatalf("unexpected extracted error: %+v", extracted)
	}
	if !errors.Is(wrapped, sentinel) {
		t.Fatalf("expected errors.Is(wrapped, sentinel) to be true")
	}
	if IsRetryable(errors.New("plain error")) {
		t.Fatalf("expected IsRetryable(plain) to be false")
	}
	nonRetry := &ProviderError{Provider: "anthropic", Status: 400, Retryable: ClassifyStatus(400)}
	if IsRetryable(nonRetry) {
		t.Fatalf("expected 400 ProviderError to not be retryable")
	}
}

func FuzzChatRequestUnmarshal(f *testing.F) {
	f.Add([]byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	f.Add([]byte(`{"model":"gpt-4o","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}],"temperature":0,"seed":1}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`not-json`))

	f.Fuzz(func(_ *testing.T, data []byte) {
		var req ChatRequest
		if err := json.Unmarshal(data, &req); err != nil {
			return
		}
		_, _ = json.Marshal(req)
	})
}
