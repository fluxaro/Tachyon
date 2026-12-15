package provider

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
)

// StreamOptions configures optional streaming behavior in a ChatRequest.
type StreamOptions struct {
	IncludeUsage bool `json:"include_usage,omitempty"`
}

// ImageURL represents an image_url content part in a multimodal message.
type ImageURL struct {
	URL    string `json:"url"`
	Detail string `json:"detail,omitempty"`
}

// ContentPart represents a single part in a multimodal message content array.
type ContentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *ImageURL `json:"image_url,omitempty"`
}

// Content represents message content, accepting either a JSON string or an
// array of ContentPart values on the wire.
type Content struct {
	rawString *string
	parts     []ContentPart
}

// NewTextContent creates a string-backed Content value.
func NewTextContent(text string) Content {
	return Content{rawString: &text}
}

// NewPartsContent creates a parts-backed Content value.
func NewPartsContent(parts ...ContentPart) Content {
	cp := make([]ContentPart, len(parts))
	copy(cp, parts)
	return Content{parts: cp}
}

// Text returns the concatenated text of the content. For string content it
// returns the string; for part arrays it concatenates all text parts.
func (c Content) Text() string {
	if c.rawString != nil {
		return *c.rawString
	}
	if len(c.parts) == 0 {
		return ""
	}
	var b strings.Builder
	for _, p := range c.parts {
		if p.Type == "text" || p.Text != "" {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

// Parts returns a copy of the content parts if the content is array-backed, or nil.
func (c Content) Parts() []ContentPart {
	if c.parts == nil {
		return nil
	}
	cp := make([]ContentPart, len(c.parts))
	copy(cp, c.parts)
	return cp
}

// IsParts reports whether the content is represented as an array of parts.
func (c Content) IsParts() bool {
	return c.parts != nil
}

// MarshalJSON implements json.Marshaler.
func (c Content) MarshalJSON() ([]byte, error) {
	if c.parts != nil {
		return json.Marshal(c.parts)
	}
	if c.rawString != nil {
		return json.Marshal(*c.rawString)
	}
	return []byte("null"), nil
}

// UnmarshalJSON implements json.Unmarshaler.
func (c *Content) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		c.rawString = nil
		c.parts = nil
		return nil
	}
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		c.rawString = &s
		c.parts = nil
		return nil
	case '[':
		var parts []ContentPart
		if err := json.Unmarshal(trimmed, &parts); err != nil {
			return err
		}
		c.parts = parts
		c.rawString = nil
		return nil
	default:
		return fmt.Errorf("provider: content must be string or array")
	}
}

// FunctionCall represents the function name and JSON arguments in a ToolCall.
type FunctionCall struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// ToolCall represents a tool call requested by the model.
type ToolCall struct {
	Index    *int         `json:"index,omitempty"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function FunctionCall `json:"function"`
}

// Message represents a single message in a chat conversation.
type Message struct {
	Role       string     `json:"role"`
	Content    Content    `json:"content"`
	Name       string     `json:"name,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

// ChatRequest represents an OpenAI-compatible chat completion request while
// preserving arbitrary unknown fields in Extra.
type ChatRequest struct {
	Model          string                     `json:"model"`
	Messages       []Message                  `json:"messages"`
	Stream         bool                       `json:"stream,omitempty"`
	StreamOptions  *StreamOptions             `json:"stream_options,omitempty"`
	Temperature    *float64                   `json:"temperature,omitempty"`
	TopP           *float64                   `json:"top_p,omitempty"`
	MaxTokens      *int                       `json:"max_tokens,omitempty"`
	Stop           json.RawMessage            `json:"stop,omitempty"`
	Tools          json.RawMessage            `json:"tools,omitempty"`
	ToolChoice     json.RawMessage            `json:"tool_choice,omitempty"`
	ResponseFormat json.RawMessage            `json:"response_format,omitempty"`
	User           string                     `json:"user,omitempty"`
	N              *int                       `json:"n,omitempty"`
	Extra          map[string]json.RawMessage `json:"-"`
}

var chatRequestKnownKeys = []string{
	"model",
	"messages",
	"stream",
	"stream_options",
	"temperature",
	"top_p",
	"max_tokens",
	"stop",
	"tools",
	"tool_choice",
	"response_format",
	"user",
	"n",
}

// MarshalJSON implements json.Marshaler, merging Extra fields without
// overwriting typed fields.
func (r ChatRequest) MarshalJSON() ([]byte, error) {
	type alias ChatRequest
	base, err := json.Marshal(alias(r))
	if err != nil {
		return nil, err
	}
	if len(r.Extra) == 0 {
		return base, nil
	}
	return marshalWithExtra(base, r.Extra)
}

// UnmarshalJSON implements json.Unmarshaler, capturing unknown fields in Extra.
func (r *ChatRequest) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		*r = ChatRequest{}
		return nil
	}
	type alias ChatRequest
	var a alias
	if err := json.Unmarshal(trimmed, &a); err != nil {
		return err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	for _, k := range chatRequestKnownKeys {
		delete(raw, k)
	}
	if len(raw) > 0 {
		a.Extra = raw
	}
	*r = ChatRequest(a)
	return nil
}

// Usage reports token counts for a completion or embedding request.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens,omitempty"`
	TotalTokens      int `json:"total_tokens"`
}

// Choice represents a single completion choice in a non-streaming ChatResponse.
type Choice struct {
	Index        int     `json:"index"`
	Message      Message `json:"message"`
	FinishReason *string `json:"finish_reason"`
}

// ChatResponse represents an OpenAI chat.completion response.
type ChatResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   *Usage   `json:"usage,omitempty"`
}

// Delta represents an incremental message update in a streaming chunk.
type Delta struct {
	Role      string     `json:"role,omitempty"`
	Content   string     `json:"content,omitempty"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`
}

// ChunkChoice represents a single choice in a streaming chat completion chunk.
type ChunkChoice struct {
	Index        int     `json:"index"`
	Delta        Delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

// Chunk represents an OpenAI chat.completion.chunk SSE payload.
type Chunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []ChunkChoice `json:"choices"`
	Usage   *Usage        `json:"usage,omitempty"`
}

// IsEmpty reports whether the chunk carries no content, tool calls, role,
// finish reason, or usage information.
func (c *Chunk) IsEmpty() bool {
	if c == nil {
		return true
	}
	if c.Usage != nil {
		return false
	}
	for i := range c.Choices {
		ch := &c.Choices[i]
		if ch.Delta.Content != "" || ch.Delta.Role != "" || len(ch.Delta.ToolCalls) > 0 || ch.FinishReason != nil {
			return false
		}
	}
	return true
}

// EmbedRequest represents an OpenAI embeddings request while preserving
// unknown fields in Extra.
type EmbedRequest struct {
	Model string                     `json:"model"`
	Input []string                   `json:"input"`
	Extra map[string]json.RawMessage `json:"-"`
}

// MarshalJSON implements json.Marshaler, merging Extra fields without
// overwriting typed fields.
func (r EmbedRequest) MarshalJSON() ([]byte, error) {
	type alias EmbedRequest
	base, err := json.Marshal(alias(r))
	if err != nil {
		return nil, err
	}
	if len(r.Extra) == 0 {
		return base, nil
	}
	return marshalWithExtra(base, r.Extra)
}

func marshalWithExtra(base []byte, extra map[string]json.RawMessage) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(base, &m); err != nil {
		return nil, err
	}
	for k, v := range extra {
		if len(v) == 0 {
			continue
		}
		if _, exists := m[k]; !exists {
			m[k] = v
		}
	}
	return json.Marshal(m)
}

// UnmarshalJSON implements json.Unmarshaler, capturing unknown fields in Extra.
func (r *EmbedRequest) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		*r = EmbedRequest{}
		return nil
	}
	type alias EmbedRequest
	var a alias
	if err := json.Unmarshal(trimmed, &a); err != nil {
		return err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	delete(raw, "model")
	delete(raw, "input")
	if len(raw) > 0 {
		a.Extra = maps.Clone(raw)
	}
	*r = EmbedRequest(a)
	return nil
}

// Embedding represents a single embedding vector in an EmbedResponse.
type Embedding struct {
	Object    string    `json:"object,omitempty"`
	Index     int       `json:"index"`
	Embedding []float32 `json:"embedding"`
}

// EmbedResponse represents an OpenAI embeddings response.
type EmbedResponse struct {
	Object string      `json:"object,omitempty"`
	Data   []Embedding `json:"data"`
	Model  string      `json:"model,omitempty"`
	Usage  *Usage      `json:"usage,omitempty"`
}
