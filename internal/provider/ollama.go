package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultOllamaBaseURL = "http://localhost:11434"
	defaultOllamaTimeout = 120 * time.Second
	maxOllamaLineBytes   = 1 << 20
)

// OllamaOptions configures a native Ollama provider adapter.
type OllamaOptions struct {
	Name         string
	BaseURL      string
	Headers      map[string]string
	Timeout      time.Duration
	TTFTTimeout  time.Duration
	MaxIdleConns int
	Version      string
}

// Ollama implements Provider against the native Ollama REST API
// (/api/chat, /api/embed, /api/tags).
type Ollama struct {
	name        string
	baseURL     string
	headers     map[string]string
	timeout     time.Duration
	ttftTimeout time.Duration
	userAgent   string
	client      *http.Client
}

// NewOllama creates a new native Ollama Provider adapter.
func NewOllama(opts OllamaOptions) *Ollama {
	baseURL := strings.TrimRight(opts.BaseURL, "/")
	if baseURL == "" {
		baseURL = defaultOllamaBaseURL
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultOllamaTimeout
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

	return &Ollama{
		name:        opts.Name,
		baseURL:     baseURL,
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
func (o *Ollama) Name() string {
	return o.name
}

type ollamaChatRequest struct {
	Model    string          `json:"model"`
	Messages []ollamaMessage `json:"messages"`
	Stream   bool            `json:"stream"`
	Options  *ollamaOptions  `json:"options,omitempty"`
	Tools    json.RawMessage `json:"tools,omitempty"`
}

type ollamaMessage struct {
	Role      string     `json:"role"`
	Content   string     `json:"content"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`
}

type ollamaOptions struct {
	Temperature *float64 `json:"temperature,omitempty"`
	TopP        *float64 `json:"top_p,omitempty"`
	NumPredict  *int     `json:"num_predict,omitempty"`
	Stop        []string `json:"stop,omitempty"`
}

type ollamaChatResponse struct {
	Model           string        `json:"model"`
	CreatedAt       string        `json:"created_at"`
	Message         ollamaMessage `json:"message"`
	Done            bool          `json:"done"`
	DoneReason      string        `json:"done_reason"`
	PromptEvalCount int           `json:"prompt_eval_count"`
	EvalCount       int           `json:"eval_count"`
}

type ollamaEmbedRequest struct {
	Model string   `json:"model"`
	Input []string `json:"input"`
}

type ollamaEmbedResponse struct {
	Model           string      `json:"model"`
	Embeddings      [][]float32 `json:"embeddings"`
	PromptEvalCount int         `json:"prompt_eval_count"`
}

type ollamaTagsResponse struct {
	Models []struct {
		Name string `json:"name"`
	} `json:"models"`
}

func buildOllamaChatRequest(req *ChatRequest, stream bool) (*ollamaChatRequest, error) {
	msgs := make([]ollamaMessage, len(req.Messages))
	for i, m := range req.Messages {
		msgs[i] = ollamaMessage{
			Role:      m.Role,
			Content:   m.Content.Text(),
			ToolCalls: m.ToolCalls,
		}
	}

	var opts *ollamaOptions
	var stop []string
	if len(req.Stop) > 0 && !bytes.Equal(bytes.TrimSpace(req.Stop), []byte("null")) {
		var single string
		if err := json.Unmarshal(req.Stop, &single); err == nil {
			stop = []string{single}
		} else if err := json.Unmarshal(req.Stop, &stop); err != nil {
			return nil, fmt.Errorf("invalid stop parameter: %w", err)
		}
	}

	if req.Temperature != nil || req.TopP != nil || req.MaxTokens != nil || len(stop) > 0 {
		opts = &ollamaOptions{
			Temperature: req.Temperature,
			TopP:        req.TopP,
			NumPredict:  req.MaxTokens,
			Stop:        stop,
		}
	}

	return &ollamaChatRequest{
		Model:    req.Model,
		Messages: msgs,
		Stream:   stream,
		Options:  opts,
		Tools:    req.Tools,
	}, nil
}

// Chat sends a non-streaming chat completion request to {base}/api/chat.
func (o *Ollama) Chat(ctx context.Context, req *ChatRequest) (*ChatResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()

	oReq, err := buildOllamaChatRequest(req, false)
	if err != nil {
		return nil, &ProviderError{Provider: o.name, Status: http.StatusBadRequest, Retryable: false, Err: err}
	}

	var oResp ollamaChatResponse
	if err := o.doJSON(ctx, http.MethodPost, "/api/chat", oReq, &oResp); err != nil {
		return nil, err
	}

	created := parseOllamaTime(oResp.CreatedAt)
	finish := mapOllamaDoneReason(oResp.DoneReason)
	usage := &Usage{
		PromptTokens:     oResp.PromptEvalCount,
		CompletionTokens: oResp.EvalCount,
		TotalTokens:      oResp.PromptEvalCount + oResp.EvalCount,
	}

	return &ChatResponse{
		ID:      fmt.Sprintf("ollama-%d", created),
		Object:  "chat.completion",
		Created: created,
		Model:   oResp.Model,
		Choices: []Choice{
			{
				Index: 0,
				Message: Message{
					Role:      oResp.Message.Role,
					Content:   NewTextContent(oResp.Message.Content),
					ToolCalls: oResp.Message.ToolCalls,
				},
				FinishReason: finish,
			},
		},
		Usage: usage,
	}, nil
}

// ChatStream sends a streaming chat completion request to {base}/api/chat
// and returns a pull-based Stream over Ollama's NDJSON responses.
func (o *Ollama) ChatStream(ctx context.Context, req *ChatRequest) (Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, o.timeout)

	oReq, err := buildOllamaChatRequest(req, true)
	if err != nil {
		cancel()
		return nil, &ProviderError{Provider: o.name, Status: http.StatusBadRequest, Retryable: false, Err: err}
	}

	httpReq, err := o.newRequest(ctx, http.MethodPost, "/api/chat", oReq)
	if err != nil {
		cancel()
		return nil, err
	}

	resp, err := o.client.Do(httpReq) //nolint:bodyclose // body is owned and closed by ollamaStream
	if err != nil {
		cancel()
		return nil, &ProviderError{
			Provider:  o.name,
			Status:    0,
			Retryable: true,
			Err:       err,
		}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer func() { _ = resp.Body.Close() }()
		cancel()
		return nil, o.parseErrorResponse(resp)
	}

	return newOllamaStream(ctx, cancel, o.name, resp.Body, o.ttftTimeout), nil
}

// Embed sends an embeddings request to {base}/api/embed.
func (o *Ollama) Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()

	oReq := ollamaEmbedRequest{
		Model: req.Model,
		Input: req.Input,
	}
	var oResp ollamaEmbedResponse
	if err := o.doJSON(ctx, http.MethodPost, "/api/embed", oReq, &oResp); err != nil {
		return nil, err
	}

	data := make([]Embedding, len(oResp.Embeddings))
	for i, vec := range oResp.Embeddings {
		data[i] = Embedding{
			Object:    "embedding",
			Index:     i,
			Embedding: vec,
		}
	}

	var usage *Usage
	if oResp.PromptEvalCount > 0 {
		usage = &Usage{
			PromptTokens: oResp.PromptEvalCount,
			TotalTokens:  oResp.PromptEvalCount,
		}
	}

	return &EmbedResponse{
		Object: "list",
		Data:   data,
		Model:  oResp.Model,
		Usage:  usage,
	}, nil
}

// ListModels returns the list of locally available model names via GET /api/tags.
func (o *Ollama) ListModels(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()

	var resp ollamaTagsResponse
	if err := o.doJSON(ctx, http.MethodGet, "/api/tags", nil, &resp); err != nil {
		return nil, err
	}
	names := make([]string, len(resp.Models))
	for i, m := range resp.Models {
		names[i] = m.Name
	}
	return names, nil
}

func (o *Ollama) doJSON(ctx context.Context, method, path string, payload any, out any) error {
	httpReq, err := o.newRequest(ctx, method, path, payload)
	if err != nil {
		return err
	}

	resp, err := o.client.Do(httpReq)
	if err != nil {
		return &ProviderError{
			Provider:  o.name,
			Status:    0,
			Retryable: true,
			Err:       err,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return o.parseErrorResponse(resp)
	}

	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return &ProviderError{
			Provider:  o.name,
			Status:    resp.StatusCode,
			Retryable: false,
			Err:       fmt.Errorf("decode response: %w", err),
		}
	}
	return nil
}

func (o *Ollama) newRequest(ctx context.Context, method, path string, payload any) (*http.Request, error) {
	var bodyReader io.Reader
	if payload != nil {
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("provider %s: marshal request: %w", o.name, err)
		}
		bodyReader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, o.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("provider %s: build request: %w", o.name, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("User-Agent", o.userAgent)
	for k, v := range o.headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func (o *Ollama) parseErrorResponse(resp *http.Response) *ProviderError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	msg := strings.TrimSpace(string(body))

	var env struct {
		Error string `json:"error"`
	}
	if len(body) > 0 && json.Unmarshal(body, &env) == nil && env.Error != "" {
		msg = env.Error
	}
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}

	return &ProviderError{
		Provider:   o.name,
		Status:     resp.StatusCode,
		Retryable:  ClassifyStatus(resp.StatusCode),
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Err:        errors.New(msg),
	}
}

func mapOllamaDoneReason(reason string) *string {
	if reason == "" {
		return nil
	}
	var mapped string
	switch reason {
	case "stop":
		mapped = "stop"
	case "length":
		mapped = "length"
	default:
		mapped = reason
	}
	return &mapped
}

func parseOllamaTime(s string) int64 {
	if s != "" {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.Unix()
		}
	}
	return time.Now().Unix()
}

type ollamaStream struct {
	ctx           context.Context
	cancel        context.CancelFunc
	provider      string
	body          io.ReadCloser
	br            *bufio.Reader
	usage         *Usage
	sentRole      bool
	gotFirstChunk bool
	done          bool
	ttftFired     atomic.Bool
	ttftTimer     *time.Timer
	stopCtxWatch  func() bool
	closeOnce     sync.Once
}

func newOllamaStream(ctx context.Context, cancel context.CancelFunc, providerName string, body io.ReadCloser, ttftTimeout time.Duration) *ollamaStream {
	s := &ollamaStream{
		ctx:      ctx,
		cancel:   cancel,
		provider: providerName,
		body:     body,
		br:       bufio.NewReaderSize(body, 4096),
	}
	s.stopCtxWatch = context.AfterFunc(ctx, func() {
		_ = s.body.Close()
	})
	if ttftTimeout > 0 {
		s.ttftTimer = time.AfterFunc(ttftTimeout, func() {
			s.ttftFired.Store(true)
			_ = s.body.Close()
		})
	}
	return s
}

func (s *ollamaStream) Recv() (*Chunk, error) {
	if s.done {
		return nil, io.EOF
	}

	for {
		line, err := readNDJSONLine(s.br, maxOllamaLineBytes)
		if err != nil {
			if s.ttftFired.Load() {
				return nil, &ProviderError{
					Provider:  s.provider,
					Status:    http.StatusGatewayTimeout,
					Retryable: true,
					Err:       ErrTTFTTimeout,
				}
			}
			if s.ctx.Err() != nil {
				return nil, s.ctx.Err()
			}
			if errors.Is(err, io.EOF) {
				if len(bytes.TrimSpace(line)) == 0 {
					return nil, io.EOF
				}
				// Process final line without trailing newline, then mark EOF for next call.
				s.done = true
			} else {
				return nil, &ProviderError{
					Provider:  s.provider,
					Status:    0,
					Retryable: !s.gotFirstChunk,
					Err:       err,
				}
			}
		}

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}

		var obj ollamaChatResponse
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return nil, &ProviderError{
				Provider:  s.provider,
				Status:    0,
				Retryable: !s.gotFirstChunk,
				Err:       fmt.Errorf("decode ndjson chunk: %w", err),
			}
		}

		delta := Delta{
			Content:   obj.Message.Content,
			ToolCalls: obj.Message.ToolCalls,
		}
		if !s.sentRole {
			role := obj.Message.Role
			if role == "" {
				role = "assistant"
			}
			delta.Role = role
			s.sentRole = true
		}

		var finish *string
		var usage *Usage
		if obj.Done {
			s.done = true
			reason := obj.DoneReason
			if reason == "" {
				reason = "stop"
			}
			finish = mapOllamaDoneReason(reason)
			usage = &Usage{
				PromptTokens:     obj.PromptEvalCount,
				CompletionTokens: obj.EvalCount,
				TotalTokens:      obj.PromptEvalCount + obj.EvalCount,
			}
			s.usage = usage
		}

		chunk := &Chunk{
			ID:      "ollama-stream",
			Object:  "chat.completion.chunk",
			Created: parseOllamaTime(obj.CreatedAt),
			Model:   obj.Model,
			Choices: []ChunkChoice{
				{
					Index:        0,
					Delta:        delta,
					FinishReason: finish,
				},
			},
			Usage: usage,
		}

		if !chunk.IsEmpty() && !s.gotFirstChunk {
			s.gotFirstChunk = true
			if s.ttftTimer != nil {
				s.ttftTimer.Stop()
			}
		}
		return chunk, nil
	}
}

func readNDJSONLine(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(buf)+len(frag) > maxBytes {
			return nil, fmt.Errorf("ndjson line exceeds %d bytes", maxBytes)
		}
		if len(buf) == 0 && !errors.Is(err, bufio.ErrBufferFull) {
			return frag, err
		}
		buf = append(buf, frag...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return buf, err
		}
	}
}

func (s *ollamaStream) Usage() *Usage {
	return s.usage
}

func (s *ollamaStream) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		if s.ttftTimer != nil {
			s.ttftTimer.Stop()
		}
		if s.stopCtxWatch != nil {
			s.stopCtxWatch()
		}
		closeErr = s.body.Close()
		s.cancel()
	})
	return closeErr
}
