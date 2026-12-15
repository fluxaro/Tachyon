package provider

import (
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

	"github.com/fluxaro/tachyon/internal/stream"
)

type geminiStream struct {
	ctx           context.Context
	cancel        context.CancelFunc
	provider      string
	model         string
	body          io.ReadCloser
	reader        *stream.Reader
	usage         *Usage
	sentRole      bool
	callSeq       int
	gotFirstChunk bool
	ttftFired     atomic.Bool
	ttftTimer     *time.Timer
	stopCtxWatch  func() bool
	closeOnce     sync.Once
}

func newGeminiStream(ctx context.Context, cancel context.CancelFunc, providerName, model string, body io.ReadCloser, ttftTimeout time.Duration) *geminiStream {
	s := &geminiStream{
		ctx:      ctx,
		cancel:   cancel,
		provider: providerName,
		model:    model,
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

func (s *geminiStream) Recv() (*Chunk, error) {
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

		chunk, err := s.decodePayload(ev.Data)
		if err != nil {
			return nil, err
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

func (s *geminiStream) decodePayload(data []byte) (*Chunk, error) {
	var resp geminiResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, &ProviderError{
			Provider:  s.provider,
			Status:    0,
			Retryable: !s.gotFirstChunk,
			Err:       fmt.Errorf("decode gemini payload: %w", err),
		}
	}

	if resp.PromptFeedback != nil && resp.PromptFeedback.BlockReason != "" && len(resp.Candidates) == 0 {
		return nil, &ProviderError{
			Provider:  s.provider,
			Status:    http.StatusBadRequest,
			Retryable: false,
			Err:       fmt.Errorf("content_filter: %s", resp.PromptFeedback.BlockReason),
		}
	}

	var delta Delta
	var finish *string
	if len(resp.Candidates) > 0 {
		c := resp.Candidates[0]
		finish = mapGeminiFinishReason(c.FinishReason)
		var text strings.Builder
		for _, p := range c.Content.Parts {
			if p.Text != "" {
				text.WriteString(p.Text)
			}
			if p.FunctionCall != nil {
				idx := s.callSeq
				s.callSeq++
				delta.ToolCalls = append(delta.ToolCalls, ToolCall{
					Index: &idx,
					ID:    fmt.Sprintf("call_%d", idx),
					Type:  "function",
					Function: FunctionCall{
						Name:      p.FunctionCall.Name,
						Arguments: string(p.FunctionCall.Args),
					},
				})
			}
		}
		delta.Content = text.String()
		if !s.sentRole && (delta.Content != "" || len(delta.ToolCalls) > 0) {
			delta.Role = "assistant"
			s.sentRole = true
		}
	}

	var usage *Usage
	if resp.UsageMetadata != nil {
		usage = &Usage{
			PromptTokens:     resp.UsageMetadata.PromptTokenCount,
			CompletionTokens: resp.UsageMetadata.CandidatesTokenCount,
			TotalTokens:      resp.UsageMetadata.TotalTokenCount,
		}
		s.usage = usage
	}

	return &Chunk{
		ID:      "gemini-stream",
		Object:  "chat.completion.chunk",
		Created: time.Now().Unix(),
		Model:   s.model,
		Choices: []ChunkChoice{{
			Index:        0,
			Delta:        delta,
			FinishReason: finish,
		}},
		Usage: usage,
	}, nil
}

func (s *geminiStream) Usage() *Usage {
	return s.usage
}

func (s *geminiStream) Close() error {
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
