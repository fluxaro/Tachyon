package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fluxaro/tachyon/internal/stream"
)

const (
	defaultOpenAITimeout = 60 * time.Second
	maxErrorBodyBytes    = 64 << 10
)

// OpenAIOptions configures an OpenAI or OpenAI-compatible provider adapter.
type OpenAIOptions struct {
	Name              string
	BaseURL           string
	APIKey            string
	Headers           map[string]string
	Timeout           time.Duration
	TTFTTimeout       time.Duration
	MaxIdleConns      int
	ForceIncludeUsage bool
	Version           string
}

// OpenAI implements Provider for OpenAI and OpenAI-compatible upstreams
// (openai, deepseek, openai_compat, vLLM).
type OpenAI struct {
	name              string
	baseURL           string
	apiKey            string
	headers           map[string]string
	timeout           time.Duration
	ttftTimeout       time.Duration
	forceIncludeUsage bool
	userAgent         string
	client            *http.Client
}

// NewOpenAI creates a new OpenAI-compatible Provider adapter.
func NewOpenAI(opts OpenAIOptions) *OpenAI {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultOpenAITimeout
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

	return &OpenAI{
		name:              opts.Name,
		baseURL:           strings.TrimRight(opts.BaseURL, "/"),
		apiKey:            opts.APIKey,
		headers:           hdrs,
		timeout:           timeout,
		ttftTimeout:       ttft,
		forceIncludeUsage: opts.ForceIncludeUsage,
		userAgent:         "tachyon/" + ver,
		client: NewHTTPClient(TransportOptions{
			MaxIdleConnsPerHost: opts.MaxIdleConns,
			TTFTTimeout:         ttft,
		}),
	}
}

// Name returns the configured provider name.
func (p *OpenAI) Name() string {
	return p.name
}

// Chat sends a non-streaming chat completion request to {base}/chat/completions.
func (p *OpenAI) Chat(ctx context.Context, req *ChatRequest) (*ChatResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	outReq := *req
	outReq.Stream = false

	var resp ChatResponse
	if err := p.doJSON(ctx, "/chat/completions", &outReq, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Embed sends an embeddings request to {base}/embeddings.
func (p *OpenAI) Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	var resp EmbedResponse
	if err := p.doJSON(ctx, "/embeddings", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ChatStream sends a streaming chat completion request to {base}/chat/completions
// and returns a pull-based Stream.
func (p *OpenAI) ChatStream(ctx context.Context, req *ChatRequest) (Stream, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)

	outReq := *req
	outReq.Stream = true
	if p.forceIncludeUsage {
		outReq.StreamOptions = &StreamOptions{IncludeUsage: true}
	}

	httpReq, err := p.newRequest(ctx, "/chat/completions", &outReq)
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := p.client.Do(httpReq) //nolint:bodyclose // body is owned and closed by openAIStream
	if err != nil {
		cancel()
		return nil, &ProviderError{
			Provider:  p.name,
			Status:    0,
			Retryable: true,
			Err:       err,
		}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer func() { _ = resp.Body.Close() }()
		cancel()
		return nil, p.parseErrorResponse(resp)
	}

	return newOpenAIStream(ctx, cancel, p.name, resp.Body, p.ttftTimeout), nil
}

func (p *OpenAI) doJSON(ctx context.Context, path string, payload any, out any) error {
	httpReq, err := p.newRequest(ctx, path, payload)
	if err != nil {
		return err
	}

	resp, err := p.client.Do(httpReq)
	if err != nil {
		return &ProviderError{
			Provider:  p.name,
			Status:    0,
			Retryable: true,
			Err:       err,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return p.parseErrorResponse(resp)
	}

	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return &ProviderError{
			Provider:  p.name,
			Status:    resp.StatusCode,
			Retryable: false,
			Err:       fmt.Errorf("decode response: %w", err),
		}
	}
	return nil
}

func (p *OpenAI) newRequest(ctx context.Context, path string, payload any) (*http.Request, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("provider %s: marshal request: %w", p.name, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("provider %s: build request: %w", p.name, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", p.userAgent)
	if p.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.apiKey)
	}
	for k, v := range p.headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

type openAIErrorEnvelope struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
}

func (p *OpenAI) parseErrorResponse(resp *http.Response) *ProviderError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	msg := strings.TrimSpace(string(body))

	var env openAIErrorEnvelope
	if len(body) > 0 && json.Unmarshal(body, &env) == nil && env.Error.Message != "" {
		msg = env.Error.Message
	}
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}

	return &ProviderError{
		Provider:   p.name,
		Status:     resp.StatusCode,
		Retryable:  ClassifyStatus(resp.StatusCode),
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Err:        errors.New(msg),
	}
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(val); err == nil {
		d := time.Until(t)
		if d > 0 {
			return d
		}
	}
	return 0
}

type openAIStream struct {
	ctx           context.Context
	cancel        context.CancelFunc
	provider      string
	body          io.ReadCloser
	reader        *stream.Reader
	usage         *Usage
	gotFirstChunk bool
	ttftFired     atomic.Bool
	ttftTimer     *time.Timer
	stopCtxWatch  func() bool
	closeOnce     sync.Once
}

func newOpenAIStream(ctx context.Context, cancel context.CancelFunc, providerName string, body io.ReadCloser, ttftTimeout time.Duration) *openAIStream {
	s := &openAIStream{
		ctx:      ctx,
		cancel:   cancel,
		provider: providerName,
		body:     body,
		reader:   stream.NewReader(body, stream.ReaderOptions{}),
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

func (s *openAIStream) Recv() (*Chunk, error) {
	for {
		ev, err := s.reader.Next()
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
				return nil, io.EOF
			}
			// Connection drop or read error mid-stream: retryable only if no
			// non-empty chunk has been delivered to the caller yet.
			return nil, &ProviderError{
				Provider:  s.provider,
				Status:    0,
				Retryable: !s.gotFirstChunk,
				Err:       err,
			}
		}

		if ev.IsDone() {
			return nil, io.EOF
		}
		if len(ev.Data) == 0 {
			continue
		}

		var chunk Chunk
		if err := json.Unmarshal(ev.Data, &chunk); err != nil {
			return nil, &ProviderError{
				Provider:  s.provider,
				Status:    0,
				Retryable: !s.gotFirstChunk,
				Err:       fmt.Errorf("decode chunk: %w", err),
			}
		}

		if chunk.Usage != nil {
			s.usage = chunk.Usage
		}
		if !chunk.IsEmpty() && !s.gotFirstChunk {
			s.gotFirstChunk = true
			if s.ttftTimer != nil {
				s.ttftTimer.Stop()
			}
		}
		return &chunk, nil
	}
}

func (s *openAIStream) Usage() *Usage {
	return s.usage
}

func (s *openAIStream) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		if s.ttftTimer != nil {
			s.ttftTimer.Stop()
		}
		if s.stopCtxWatch != nil {
			s.stopCtxWatch()
		}
		closeErr = s.body.Close()
		_ = s.reader.Close()
		s.cancel()
	})
	return closeErr
}
