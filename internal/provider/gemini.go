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
	defaultGeminiBaseURL = "https://generativelanguage.googleapis.com"
	defaultGeminiTimeout = 60 * time.Second
)

// GeminiOptions configures a Google Gemini REST API provider adapter.
type GeminiOptions struct {
	Name         string
	BaseURL      string
	APIKey       string
	Headers      map[string]string
	Timeout      time.Duration
	TTFTTimeout  time.Duration
	MaxIdleConns int
	Version      string
}

// Gemini implements Provider for the Google Gemini REST API.
type Gemini struct {
	name        string
	baseURL     string
	apiKey      string
	headers     map[string]string
	timeout     time.Duration
	ttftTimeout time.Duration
	userAgent   string
	client      *http.Client
}

// NewGemini creates a new Gemini Provider adapter.
func NewGemini(opts GeminiOptions) *Gemini {
	baseURL := strings.TrimRight(opts.BaseURL, "/")
	if baseURL == "" {
		baseURL = defaultGeminiBaseURL
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultGeminiTimeout
	}
	ttft := opts.TTFTTimeout
	if ttft <= 0 {
		ttft = defaultResponseHeaderWait
	}
	ver := opts.Version
	if ver == "" {
		ver = "dev"
	}
	hdrs := make(map[string]string, len(opts.Headers))
	for k, v := range opts.Headers {
		hdrs[k] = v
	}

	return &Gemini{
		name:        opts.Name,
		baseURL:     baseURL,
		apiKey:      opts.APIKey,
		headers:     hdrs,
		timeout:     timeout,
		ttftTimeout: ttft,
		userAgent:   "tachyon/" + ver,
		client: NewHTTPClient(TransportOptions{
			MaxIdleConnsPerHost: opts.MaxIdleConns,
			TTFTTimeout:         ttft,
		}),
	}
}

// Name returns the configured provider name.
func (g *Gemini) Name() string {
	return g.name
}

type geminiRequest struct {
	SystemInstruction *geminiContent          `json:"systemInstruction,omitempty"`
	Contents          []geminiContent         `json:"contents"`
	GenerationConfig  *geminiGenerationConfig `json:"generationConfig,omitempty"`
	Tools             []geminiToolSet         `json:"tools,omitempty"`
}

type geminiContent struct {
	Role  string       `json:"role,omitempty"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text             string                  `json:"text,omitempty"`
	InlineData       *geminiInlineData       `json:"inlineData,omitempty"`
	FunctionCall     *geminiFunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *geminiFunctionResponse `json:"functionResponse,omitempty"`
}

type geminiInlineData struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

type geminiFunctionCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

type geminiFunctionResponse struct {
	Name     string          `json:"name"`
	Response json.RawMessage `json:"response"`
}

type geminiGenerationConfig struct {
	Temperature      *float64 `json:"temperature,omitempty"`
	TopP             *float64 `json:"topP,omitempty"`
	MaxOutputTokens  *int     `json:"maxOutputTokens,omitempty"`
	StopSequences    []string `json:"stopSequences,omitempty"`
	ResponseMimeType string   `json:"responseMimeType,omitempty"`
}

type geminiToolSet struct {
	FunctionDeclarations []geminiFunctionDecl `json:"functionDeclarations"`
}

type geminiFunctionDecl struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

type geminiResponse struct {
	Candidates []struct {
		Content      geminiContent `json:"content"`
		FinishReason string        `json:"finishReason"`
	} `json:"candidates"`
	PromptFeedback *struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	UsageMetadata *geminiUsage `json:"usageMetadata"`
}

type geminiUsage struct {
	PromptTokenCount     int `json:"promptTokenCount"`
	CandidatesTokenCount int `json:"candidatesTokenCount"`
	TotalTokenCount      int `json:"totalTokenCount"`
}

func buildGeminiRequest(req *ChatRequest) (*geminiRequest, error) {
	var sysParts []geminiPart
	var contents []geminiContent
	toolNamesByID := make(map[string]string)

	for _, m := range req.Messages {
		if m.Role == "system" {
			if txt := m.Content.Text(); txt != "" {
				sysParts = append(sysParts, geminiPart{Text: txt})
			}
			continue
		}

		for _, tc := range m.ToolCalls {
			if tc.ID != "" && tc.Function.Name != "" {
				toolNamesByID[tc.ID] = tc.Function.Name
			}
		}

		gc := translateMessageToGemini(m, toolNamesByID)
		if len(gc.Parts) > 0 {
			contents = append(contents, gc)
		}
	}

	var sysInst *geminiContent
	if len(sysParts) > 0 {
		sysInst = &geminiContent{Parts: sysParts}
	}

	stopSeqs, err := parseStopSequences(req.Stop)
	if err != nil {
		return nil, err
	}

	respMime := parseGeminiResponseMime(req.ResponseFormat)

	var genCfg *geminiGenerationConfig
	if req.Temperature != nil || req.TopP != nil || req.MaxTokens != nil || len(stopSeqs) > 0 || respMime != "" {
		genCfg = &geminiGenerationConfig{
			Temperature:      req.Temperature,
			TopP:             req.TopP,
			MaxOutputTokens:  req.MaxTokens,
			StopSequences:    stopSeqs,
			ResponseMimeType: respMime,
		}
	}

	tools, err := translateGeminiTools(req.Tools)
	if err != nil {
		return nil, err
	}

	return &geminiRequest{
		SystemInstruction: sysInst,
		Contents:          contents,
		GenerationConfig:  genCfg,
		Tools:             tools,
	}, nil
}

func translateMessageToGemini(m Message, toolNamesByID map[string]string) geminiContent {
	if m.Role == "tool" {
		name := m.Name
		if name == "" {
			name = toolNamesByID[m.ToolCallID]
		}
		if name == "" {
			name = m.ToolCallID
		}
		txt := m.Content.Text()
		var respJSON json.RawMessage
		if json.Valid([]byte(txt)) && strings.HasPrefix(strings.TrimSpace(txt), "{") {
			respJSON = json.RawMessage(txt)
		} else {
			respJSON, _ = json.Marshal(map[string]string{"result": txt})
		}
		return geminiContent{
			Role: "user",
			Parts: []geminiPart{{
				FunctionResponse: &geminiFunctionResponse{
					Name:     name,
					Response: respJSON,
				},
			}},
		}
	}

	role := "user"
	if m.Role == "assistant" {
		role = "model"
	}

	var parts []geminiPart
	if m.Content.IsParts() {
		for _, p := range m.Content.Parts() {
			switch p.Type {
			case "text":
				if p.Text != "" {
					parts = append(parts, geminiPart{Text: p.Text})
				}
			case "image_url":
				if p.ImageURL != nil && strings.HasPrefix(p.ImageURL.URL, "data:") {
					src := parseImageSource(p.ImageURL.URL)
					if src.Type == "base64" {
						parts = append(parts, geminiPart{
							InlineData: &geminiInlineData{
								MimeType: src.MediaType,
								Data:     src.Data,
							},
						})
					}
				}
			}
		}
	} else if txt := m.Content.Text(); txt != "" {
		parts = append(parts, geminiPart{Text: txt})
	}

	for _, tc := range m.ToolCalls {
		args := json.RawMessage(`{}`)
		if strings.TrimSpace(tc.Function.Arguments) != "" {
			args = json.RawMessage(tc.Function.Arguments)
		}
		parts = append(parts, geminiPart{
			FunctionCall: &geminiFunctionCall{
				Name: tc.Function.Name,
				Args: args,
			},
		})
	}

	return geminiContent{Role: role, Parts: parts}
}

func parseGeminiResponseMime(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var rf struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(trimmed, &rf) == nil && rf.Type == "json_object" {
		return "application/json"
	}
	return ""
}

func translateGeminiTools(rawTools json.RawMessage) ([]geminiToolSet, error) {
	trimmed := bytes.TrimSpace(rawTools)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var oaTools []struct {
		Function struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
		} `json:"function"`
	}
	if err := json.Unmarshal(trimmed, &oaTools); err != nil {
		return nil, fmt.Errorf("invalid tools: %w", err)
	}
	if len(oaTools) == 0 {
		return nil, nil
	}
	decls := make([]geminiFunctionDecl, len(oaTools))
	for i, t := range oaTools {
		decls[i] = geminiFunctionDecl{
			Name:        t.Function.Name,
			Description: t.Function.Description,
			Parameters:  t.Function.Parameters,
		}
	}
	return []geminiToolSet{{FunctionDeclarations: decls}}, nil
}

// Chat sends a non-streaming request to POST {base}/v1beta/models/{model}:generateContent.
func (g *Gemini) Chat(ctx context.Context, req *ChatRequest) (*ChatResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	gReq, err := buildGeminiRequest(req)
	if err != nil {
		return nil, &ProviderError{Provider: g.name, Status: http.StatusBadRequest, Retryable: false, Err: err}
	}

	path := fmt.Sprintf("/v1beta/models/%s:generateContent", req.Model)
	httpReq, err := g.newRequest(ctx, path, gReq)
	if err != nil {
		return nil, err
	}

	resp, err := g.client.Do(httpReq)
	if err != nil {
		return nil, &ProviderError{Provider: g.name, Status: 0, Retryable: true, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, g.parseErrorResponse(resp)
	}

	var gResp geminiResponse
	if err := json.NewDecoder(resp.Body).Decode(&gResp); err != nil {
		return nil, &ProviderError{
			Provider:  g.name,
			Status:    resp.StatusCode,
			Retryable: false,
			Err:       fmt.Errorf("decode response: %w", err),
		}
	}

	if gResp.PromptFeedback != nil && gResp.PromptFeedback.BlockReason != "" && len(gResp.Candidates) == 0 {
		return nil, &ProviderError{
			Provider:  g.name,
			Status:    http.StatusBadRequest,
			Retryable: false,
			Err:       fmt.Errorf("content_filter: %s", gResp.PromptFeedback.BlockReason),
		}
	}

	return g.translateResponse(req.Model, &gResp), nil
}

func (g *Gemini) translateResponse(model string, r *geminiResponse) *ChatResponse {
	var text strings.Builder
	var toolCalls []ToolCall
	var finish *string

	if len(r.Candidates) > 0 {
		c := r.Candidates[0]
		finish = mapGeminiFinishReason(c.FinishReason)
		for _, p := range c.Content.Parts {
			if p.Text != "" {
				text.WriteString(p.Text)
			}
			if p.FunctionCall != nil {
				idx := len(toolCalls)
				toolCalls = append(toolCalls, ToolCall{
					ID:   fmt.Sprintf("call_%d", idx),
					Type: "function",
					Function: FunctionCall{
						Name:      p.FunctionCall.Name,
						Arguments: string(p.FunctionCall.Args),
					},
				})
			}
		}
	}

	var usage *Usage
	if r.UsageMetadata != nil {
		usage = &Usage{
			PromptTokens:     r.UsageMetadata.PromptTokenCount,
			CompletionTokens: r.UsageMetadata.CandidatesTokenCount,
			TotalTokens:      r.UsageMetadata.TotalTokenCount,
		}
	}

	return &ChatResponse{
		ID:      fmt.Sprintf("gemini-%d", time.Now().UnixNano()),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   model,
		Choices: []Choice{{
			Index: 0,
			Message: Message{
				Role:      "assistant",
				Content:   NewTextContent(text.String()),
				ToolCalls: toolCalls,
			},
			FinishReason: finish,
		}},
		Usage: usage,
	}
}

// ChatStream sends a streaming request to POST {base}/v1beta/models/{model}:streamGenerateContent?alt=sse.
func (g *Gemini) ChatStream(ctx context.Context, req *ChatRequest) (Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)

	gReq, err := buildGeminiRequest(req)
	if err != nil {
		cancel()
		return nil, &ProviderError{Provider: g.name, Status: http.StatusBadRequest, Retryable: false, Err: err}
	}

	path := fmt.Sprintf("/v1beta/models/%s:streamGenerateContent?alt=sse", req.Model)
	httpReq, err := g.newRequest(ctx, path, gReq)
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := g.client.Do(httpReq) //nolint:bodyclose // body owned by geminiStream
	if err != nil {
		cancel()
		return nil, &ProviderError{Provider: g.name, Status: 0, Retryable: true, Err: err}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer func() { _ = resp.Body.Close() }()
		cancel()
		return nil, g.parseErrorResponse(resp)
	}

	return newGeminiStream(ctx, cancel, g.name, req.Model, resp.Body, g.ttftTimeout), nil
}

// Embed sends a batch embeddings request to POST {base}/v1beta/models/{model}:batchEmbedContents.
func (g *Gemini) Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	type embedPart struct {
		Text string `json:"text"`
	}
	type embedContent struct {
		Parts []embedPart `json:"parts"`
	}
	type singleEmbedReq struct {
		Model   string       `json:"model"`
		Content embedContent `json:"content"`
	}
	batchReq := struct {
		Requests []singleEmbedReq `json:"requests"`
	}{
		Requests: make([]singleEmbedReq, len(req.Input)),
	}
	modelRes := "models/" + req.Model
	for i, text := range req.Input {
		batchReq.Requests[i] = singleEmbedReq{
			Model:   modelRes,
			Content: embedContent{Parts: []embedPart{{Text: text}}},
		}
	}

	path := fmt.Sprintf("/v1beta/models/%s:batchEmbedContents", req.Model)
	httpReq, err := g.newRequest(ctx, path, batchReq)
	if err != nil {
		return nil, err
	}

	resp, err := g.client.Do(httpReq)
	if err != nil {
		return nil, &ProviderError{Provider: g.name, Status: 0, Retryable: true, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, g.parseErrorResponse(resp)
	}

	var gResp struct {
		Embeddings []struct {
			Values []float32 `json:"values"`
		} `json:"embeddings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&gResp); err != nil {
		return nil, &ProviderError{
			Provider:  g.name,
			Status:    resp.StatusCode,
			Retryable: false,
			Err:       fmt.Errorf("decode embed response: %w", err),
		}
	}

	data := make([]Embedding, len(gResp.Embeddings))
	for i, e := range gResp.Embeddings {
		data[i] = Embedding{
			Object:    "embedding",
			Index:     i,
			Embedding: e.Values,
		}
	}
	return &EmbedResponse{
		Object: "list",
		Data:   data,
		Model:  req.Model,
	}, nil
}

func (g *Gemini) newRequest(ctx context.Context, path string, payload any) (*http.Request, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("provider %s: marshal request: %w", g.name, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("provider %s: build request: %w", g.name, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", g.userAgent)
	if g.apiKey != "" {
		req.Header.Set("x-goog-api-key", g.apiKey)
	}
	for k, v := range g.headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func (g *Gemini) parseErrorResponse(resp *http.Response) *ProviderError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	msg := strings.TrimSpace(string(body))

	var env struct {
		Error struct {
			Code    int    `json:"code"`
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"error"`
	}
	var statusStr string
	if len(body) > 0 && json.Unmarshal(body, &env) == nil && env.Error.Message != "" {
		msg = env.Error.Message
		statusStr = env.Error.Status
	}
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}

	retryable := ClassifyStatus(resp.StatusCode) ||
		statusStr == "RESOURCE_EXHAUSTED" ||
		statusStr == "UNAVAILABLE"

	return &ProviderError{
		Provider:   g.name,
		Status:     resp.StatusCode,
		Retryable:  retryable,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Err:        errors.New(msg),
	}
}

func mapGeminiFinishReason(reason string) *string {
	if reason == "" {
		return nil
	}
	var mapped string
	switch reason {
	case "STOP":
		mapped = "stop"
	case "MAX_TOKENS":
		mapped = "length"
	case "SAFETY", "RECITATION", "BLOCKLIST":
		mapped = "content_filter"
	default:
		mapped = strings.ToLower(reason)
	}
	return &mapped
}
