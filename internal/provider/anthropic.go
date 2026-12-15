package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	defaultAnthropicBaseURL   = "https://api.anthropic.com"
	defaultAnthropicVersion   = "2023-06-01"
	defaultAnthropicMaxTokens = 4096
	defaultAnthropicTimeout   = 60 * time.Second
)

// ErrAnthropicEmbedUnsupported is returned when Embed is called on the
// Anthropic provider, which does not offer an embeddings endpoint.
var ErrAnthropicEmbedUnsupported = errors.New("anthropic: embeddings unsupported")

// AnthropicOptions configures an Anthropic Messages API provider adapter.
type AnthropicOptions struct {
	Name             string
	BaseURL          string
	APIKey           string
	Headers          map[string]string
	Timeout          time.Duration
	TTFTTimeout      time.Duration
	MaxIdleConns     int
	DefaultMaxTokens int
	Version          string
}

// Anthropic implements Provider for the Anthropic Messages API (/v1/messages).
type Anthropic struct {
	name             string
	baseURL          string
	apiKey           string
	headers          map[string]string
	timeout          time.Duration
	ttftTimeout      time.Duration
	defaultMaxTokens int
	userAgent        string
	client           *http.Client
}

// NewAnthropic creates a new Anthropic Provider adapter.
func NewAnthropic(opts AnthropicOptions) *Anthropic {
	baseURL := strings.TrimRight(opts.BaseURL, "/")
	if baseURL == "" {
		baseURL = defaultAnthropicBaseURL
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultAnthropicTimeout
	}
	ttft := opts.TTFTTimeout
	if ttft <= 0 {
		ttft = defaultResponseHeaderWait
	}
	maxTok := opts.DefaultMaxTokens
	if maxTok <= 0 {
		maxTok = defaultAnthropicMaxTokens
	}
	ver := opts.Version
	if ver == "" {
		ver = "dev"
	}
	hdrs := make(map[string]string, len(opts.Headers))
	for k, v := range opts.Headers {
		hdrs[k] = v
	}

	return &Anthropic{
		name:             opts.Name,
		baseURL:          baseURL,
		apiKey:           opts.APIKey,
		headers:          hdrs,
		timeout:          timeout,
		ttftTimeout:      ttft,
		defaultMaxTokens: maxTok,
		userAgent:        "tachyon/" + ver,
		client: NewHTTPClient(TransportOptions{
			MaxIdleConnsPerHost: opts.MaxIdleConns,
			TTFTTimeout:         ttft,
		}),
	}
}

// Name returns the configured provider name.
func (a *Anthropic) Name() string {
	return a.name
}

type anthropicRequest struct {
	Model         string             `json:"model"`
	MaxTokens     int                `json:"max_tokens"`
	System        string             `json:"system,omitempty"`
	Messages      []anthropicMessage `json:"messages"`
	Stream        bool               `json:"stream,omitempty"`
	Temperature   *float64           `json:"temperature,omitempty"`
	TopP          *float64           `json:"top_p,omitempty"`
	StopSequences []string           `json:"stop_sequences,omitempty"`
	Tools         []anthropicTool    `json:"tools,omitempty"`
	ToolChoice    json.RawMessage    `json:"tool_choice,omitempty"`
}

type anthropicMessage struct {
	Role    string           `json:"role"`
	Content []anthropicBlock `json:"content"`
}

type anthropicBlock struct {
	Type      string                `json:"type"`
	Text      string                `json:"text,omitempty"`
	Source    *anthropicImageSource `json:"source,omitempty"`
	ID        string                `json:"id,omitempty"`
	Name      string                `json:"name,omitempty"`
	Input     json.RawMessage       `json:"input,omitempty"`
	ToolUseID string                `json:"tool_use_id,omitempty"`
	Content   string                `json:"content,omitempty"`
}

type anthropicImageSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

type anthropicTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type anthropicResponse struct {
	ID         string           `json:"id"`
	Model      string           `json:"model"`
	Role       string           `json:"role"`
	Content    []anthropicBlock `json:"content"`
	StopReason string           `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

func buildAnthropicRequest(req *ChatRequest, stream bool, defaultMaxTokens int) (*anthropicRequest, error) {
	maxTokens := defaultMaxTokens
	if req.MaxTokens != nil && *req.MaxTokens > 0 {
		maxTokens = *req.MaxTokens
	}

	var sysParts []string
	var msgs []anthropicMessage

	for _, m := range req.Messages {
		if m.Role == "system" {
			if txt := m.Content.Text(); txt != "" {
				sysParts = append(sysParts, txt)
			}
			continue
		}

		role, blocks := translateMessageToAnthropic(m)
		if len(blocks) == 0 {
			continue
		}
		if n := len(msgs); n > 0 && msgs[n-1].Role == role {
			msgs[n-1].Content = append(msgs[n-1].Content, blocks...)
		} else {
			msgs = append(msgs, anthropicMessage{Role: role, Content: blocks})
		}
	}

	var temp *float64
	if req.Temperature != nil {
		v := *req.Temperature
		if v < 0 {
			v = 0
		} else if v > 1 {
			v = 1
		}
		temp = &v
	}

	stopSeqs, err := parseStopSequences(req.Stop)
	if err != nil {
		return nil, err
	}

	tools, toolChoice, err := translateAnthropicTools(req.Tools, req.ToolChoice)
	if err != nil {
		return nil, err
	}

	return &anthropicRequest{
		Model:         req.Model,
		MaxTokens:     maxTokens,
		System:        strings.Join(sysParts, "\n\n"),
		Messages:      msgs,
		Stream:        stream,
		Temperature:   temp,
		TopP:          req.TopP,
		StopSequences: stopSeqs,
		Tools:         tools,
		ToolChoice:    toolChoice,
	}, nil
}

func translateMessageToAnthropic(m Message) (string, []anthropicBlock) {
	if m.Role == "tool" {
		return "user", []anthropicBlock{{
			Type:      "tool_result",
			ToolUseID: m.ToolCallID,
			Content:   m.Content.Text(),
		}}
	}

	role := m.Role
	if role != "assistant" {
		role = "user"
	}

	var blocks []anthropicBlock
	if m.Content.IsParts() {
		for _, p := range m.Content.Parts() {
			switch p.Type {
			case "text":
				if p.Text != "" {
					blocks = append(blocks, anthropicBlock{Type: "text", Text: p.Text})
				}
			case "image_url":
				if p.ImageURL != nil && p.ImageURL.URL != "" {
					blocks = append(blocks, anthropicBlock{
						Type:   "image",
						Source: parseImageSource(p.ImageURL.URL),
					})
				}
			}
		}
	} else if txt := m.Content.Text(); txt != "" {
		blocks = append(blocks, anthropicBlock{Type: "text", Text: txt})
	}

	for _, tc := range m.ToolCalls {
		input := json.RawMessage(`{}`)
		if strings.TrimSpace(tc.Function.Arguments) != "" {
			input = json.RawMessage(tc.Function.Arguments)
		}
		blocks = append(blocks, anthropicBlock{
			Type:  "tool_use",
			ID:    tc.ID,
			Name:  tc.Function.Name,
			Input: input,
		})
	}

	return role, blocks
}

func parseImageSource(rawURL string) *anthropicImageSource {
	if strings.HasPrefix(rawURL, "data:") {
		rest := strings.TrimPrefix(rawURL, "data:")
		meta, data, ok := strings.Cut(rest, ",")
		if ok {
			mediaType := strings.TrimSuffix(meta, ";base64")
			return &anthropicImageSource{
				Type:      "base64",
				MediaType: mediaType,
				Data:      data,
			}
		}
	}
	return &anthropicImageSource{
		Type: "url",
		URL:  rawURL,
	}
}

func parseStopSequences(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var single string
	if err := json.Unmarshal(trimmed, &single); err == nil {
		return []string{single}, nil
	}
	var multi []string
	if err := json.Unmarshal(trimmed, &multi); err != nil {
		return nil, fmt.Errorf("invalid stop parameter: %w", err)
	}
	return multi, nil
}

func translateAnthropicTools(rawTools, rawChoice json.RawMessage) ([]anthropicTool, json.RawMessage, error) {
	trimmedChoice := bytes.TrimSpace(rawChoice)
	if len(trimmedChoice) > 0 && !bytes.Equal(trimmedChoice, []byte("null")) {
		var strChoice string
		if err := json.Unmarshal(trimmedChoice, &strChoice); err == nil && strChoice == "none" {
			return nil, nil, nil
		}
	}

	var tools []anthropicTool
	if trimmed := bytes.TrimSpace(rawTools); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		var oaTools []struct {
			Type     string `json:"type"`
			Function struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
			} `json:"function"`
		}
		if err := json.Unmarshal(trimmed, &oaTools); err != nil {
			return nil, nil, fmt.Errorf("invalid tools: %w", err)
		}
		tools = make([]anthropicTool, len(oaTools))
		for i, t := range oaTools {
			schema := t.Function.Parameters
			if len(schema) == 0 {
				schema = json.RawMessage(`{"type":"object","properties":{}}`)
			}
			tools[i] = anthropicTool{
				Name:        t.Function.Name,
				Description: t.Function.Description,
				InputSchema: schema,
			}
		}
	}

	if len(trimmedChoice) == 0 || bytes.Equal(trimmedChoice, []byte("null")) {
		return tools, nil, nil
	}

	var strChoice string
	if err := json.Unmarshal(trimmedChoice, &strChoice); err == nil {
		switch strChoice {
		case "auto":
			return tools, json.RawMessage(`{"type":"auto"}`), nil
		case "required":
			return tools, json.RawMessage(`{"type":"any"}`), nil
		}
	}

	var objChoice struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := json.Unmarshal(trimmedChoice, &objChoice); err == nil && objChoice.Function.Name != "" {
		b, _ := json.Marshal(map[string]string{
			"type": "tool",
			"name": objChoice.Function.Name,
		})
		return tools, b, nil
	}

	return tools, nil, nil
}

// Chat sends a non-streaming request to POST {base}/v1/messages.
func (a *Anthropic) Chat(ctx context.Context, req *ChatRequest) (*ChatResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()

	aReq, err := buildAnthropicRequest(req, false, a.defaultMaxTokens)
	if err != nil {
		return nil, &ProviderError{Provider: a.name, Status: http.StatusBadRequest, Retryable: false, Err: err}
	}

	httpReq, err := a.newRequest(ctx, aReq)
	if err != nil {
		return nil, err
	}

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return nil, &ProviderError{Provider: a.name, Status: 0, Retryable: true, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, a.parseErrorResponse(resp)
	}

	var aResp anthropicResponse
	if err := json.NewDecoder(resp.Body).Decode(&aResp); err != nil {
		return nil, &ProviderError{
			Provider:  a.name,
			Status:    resp.StatusCode,
			Retryable: false,
			Err:       fmt.Errorf("decode response: %w", err),
		}
	}

	return translateAnthropicResponse(&aResp), nil
}

func translateAnthropicResponse(r *anthropicResponse) *ChatResponse {
	var text strings.Builder
	var toolCalls []ToolCall
	for _, b := range r.Content {
		switch b.Type {
		case "text":
			text.WriteString(b.Text)
		case "tool_use":
			toolCalls = append(toolCalls, ToolCall{
				ID:   b.ID,
				Type: "function",
				Function: FunctionCall{
					Name:      b.Name,
					Arguments: string(b.Input),
				},
			})
		}
	}

	usage := &Usage{
		PromptTokens:     r.Usage.InputTokens,
		CompletionTokens: r.Usage.OutputTokens,
		TotalTokens:      r.Usage.InputTokens + r.Usage.OutputTokens,
	}

	return &ChatResponse{
		ID:      r.ID,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   r.Model,
		Choices: []Choice{{
			Index: 0,
			Message: Message{
				Role:      "assistant",
				Content:   NewTextContent(text.String()),
				ToolCalls: toolCalls,
			},
			FinishReason: mapAnthropicStopReason(r.StopReason),
		}},
		Usage: usage,
	}
}

// ChatStream sends a streaming request to POST {base}/v1/messages.
func (a *Anthropic) ChatStream(ctx context.Context, req *ChatRequest) (Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, a.timeout)

	aReq, err := buildAnthropicRequest(req, true, a.defaultMaxTokens)
	if err != nil {
		cancel()
		return nil, &ProviderError{Provider: a.name, Status: http.StatusBadRequest, Retryable: false, Err: err}
	}

	httpReq, err := a.newRequest(ctx, aReq)
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := a.client.Do(httpReq) //nolint:bodyclose // body owned by anthropicStream
	if err != nil {
		cancel()
		return nil, &ProviderError{Provider: a.name, Status: 0, Retryable: true, Err: err}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer func() { _ = resp.Body.Close() }()
		cancel()
		return nil, a.parseErrorResponse(resp)
	}

	return newAnthropicStream(ctx, cancel, a.name, resp.Body, a.ttftTimeout), nil
}

// Embed is unsupported by Anthropic and returns a non-retryable 400 ProviderError.
func (a *Anthropic) Embed(_ context.Context, _ *EmbedRequest) (*EmbedResponse, error) {
	return nil, &ProviderError{
		Provider:  a.name,
		Status:    http.StatusBadRequest,
		Retryable: false,
		Err:       ErrAnthropicEmbedUnsupported,
	}
}

func (a *Anthropic) newRequest(ctx context.Context, payload any) (*http.Request, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("provider %s: marshal request: %w", a.name, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/v1/messages", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("provider %s: build request: %w", a.name, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", a.userAgent)
	req.Header.Set("x-api-key", a.apiKey)
	req.Header.Set("anthropic-version", defaultAnthropicVersion)
	for k, v := range a.headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func (a *Anthropic) parseErrorResponse(resp *http.Response) *ProviderError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	msg := strings.TrimSpace(string(body))

	var env struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if len(body) > 0 && json.Unmarshal(body, &env) == nil && env.Error.Message != "" {
		msg = env.Error.Message
	}
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}

	retryable := resp.StatusCode == 529 || ClassifyStatus(resp.StatusCode)
	return &ProviderError{
		Provider:   a.name,
		Status:     resp.StatusCode,
		Retryable:  retryable,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Err:        errors.New(msg),
	}
}

func mapAnthropicStopReason(reason string) *string {
	if reason == "" {
		return nil
	}
	var mapped string
	switch reason {
	case "end_turn", "stop_sequence":
		mapped = "stop"
	case "max_tokens":
		mapped = "length"
	case "tool_use":
		mapped = "tool_calls"
	default:
		mapped = reason
	}
	return &mapped
}
