package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fluxaro/tachyon/internal/stream"
)

type anthropicStream struct {
	ctx           context.Context
	cancel        context.CancelFunc
	provider      string
	body          io.ReadCloser
	reader        *stream.Reader
	msgID         string
	model         string
	inputTokens   int
	usage         *Usage
	nextToolIndex int
	blockToTool   map[int]int
	gotFirstChunk bool
	done          bool
	ttftFired     atomic.Bool
	ttftTimer     *time.Timer
	stopCtxWatch  func() bool
	closeOnce     sync.Once
}

func newAnthropicStream(ctx context.Context, cancel context.CancelFunc, providerName string, body io.ReadCloser, ttftTimeout time.Duration) *anthropicStream {
	s := &anthropicStream{
		ctx:         ctx,
		cancel:      cancel,
		provider:    providerName,
		body:        body,
		reader:      stream.NewReader(body, stream.ReaderOptions{}),
		blockToTool: make(map[int]int),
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

func (s *anthropicStream) Recv() (*Chunk, error) {
	if s.done {
		return nil, io.EOF
	}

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

		chunk, eof, err := s.decodeEvent(ev.Name, ev.Data)
		if err != nil {
			return nil, err
		}
		if eof {
			s.done = true
			return nil, io.EOF
		}
		if chunk == nil {
			continue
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

func (s *anthropicStream) decodeEvent(name string, data []byte) (*Chunk, bool, error) {
	switch name {
	case "ping", "content_block_stop", "":
		return nil, false, nil

	case "message_stop":
		return nil, true, nil

	case "message_start":
		var payload struct {
			Message struct {
				ID    string `json:"id"`
				Model string `json:"model"`
				Usage struct {
					InputTokens int `json:"input_tokens"`
				} `json:"usage"`
			} `json:"message"`
		}
		if err := json.Unmarshal(data, &payload); err != nil {
			return nil, false, s.decodeErr(err)
		}
		s.msgID = payload.Message.ID
		s.model = payload.Message.Model
		s.inputTokens = payload.Message.Usage.InputTokens
		return &Chunk{
			ID:      s.msgID,
			Object:  "chat.completion.chunk",
			Created: time.Now().Unix(),
			Model:   s.model,
			Choices: []ChunkChoice{{
				Index: 0,
				Delta: Delta{Role: "assistant"},
			}},
		}, false, nil

	case "content_block_start":
		var payload struct {
			Index        int `json:"index"`
			ContentBlock struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"content_block"`
		}
		if err := json.Unmarshal(data, &payload); err != nil {
			return nil, false, s.decodeErr(err)
		}
		if payload.ContentBlock.Type != "tool_use" {
			return nil, false, nil
		}
		toolIdx := s.nextToolIndex
		s.nextToolIndex++
		s.blockToTool[payload.Index] = toolIdx
		return &Chunk{
			ID:      s.msgID,
			Object:  "chat.completion.chunk",
			Created: time.Now().Unix(),
			Model:   s.model,
			Choices: []ChunkChoice{{
				Index: 0,
				Delta: Delta{
					ToolCalls: []ToolCall{{
						Index: &toolIdx,
						ID:    payload.ContentBlock.ID,
						Type:  "function",
						Function: FunctionCall{
							Name: payload.ContentBlock.Name,
						},
					}},
				},
			}},
		}, false, nil

	case "content_block_delta":
		var payload struct {
			Index int `json:"index"`
			Delta struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				PartialJSON string `json:"partial_json"`
			} `json:"delta"`
		}
		if err := json.Unmarshal(data, &payload); err != nil {
			return nil, false, s.decodeErr(err)
		}
		var delta Delta
		switch payload.Delta.Type {
		case "text_delta":
			delta.Content = payload.Delta.Text
		case "input_json_delta":
			toolIdx := s.blockToTool[payload.Index]
			delta.ToolCalls = []ToolCall{{
				Index: &toolIdx,
				Function: FunctionCall{
					Arguments: payload.Delta.PartialJSON,
				},
			}}
		default:
			return nil, false, nil
		}
		return &Chunk{
			ID:      s.msgID,
			Object:  "chat.completion.chunk",
			Created: time.Now().Unix(),
			Model:   s.model,
			Choices: []ChunkChoice{{
				Index: 0,
				Delta: delta,
			}},
		}, false, nil

	case "message_delta":
		var payload struct {
			Delta struct {
				StopReason string `json:"stop_reason"`
			} `json:"delta"`
			Usage struct {
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(data, &payload); err != nil {
			return nil, false, s.decodeErr(err)
		}
		usage := &Usage{
			PromptTokens:     s.inputTokens,
			CompletionTokens: payload.Usage.OutputTokens,
			TotalTokens:      s.inputTokens + payload.Usage.OutputTokens,
		}
		s.usage = usage
		return &Chunk{
			ID:      s.msgID,
			Object:  "chat.completion.chunk",
			Created: time.Now().Unix(),
			Model:   s.model,
			Choices: []ChunkChoice{{
				Index:        0,
				FinishReason: mapAnthropicStopReason(payload.Delta.StopReason),
			}},
			Usage: usage,
		}, false, nil

	case "error":
		var payload struct {
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(data, &payload); err != nil {
			return nil, false, s.decodeErr(err)
		}
		retryable := !s.gotFirstChunk && (payload.Error.Type == "overloaded_error" || payload.Error.Type == "api_error")
		if s.gotFirstChunk {
			retryable = false
		}
		status := http.StatusBadGateway
		if payload.Error.Type == "overloaded_error" {
			status = 529
		}
		return nil, false, &ProviderError{
			Provider:  s.provider,
			Status:    status,
			Retryable: retryable,
			Err:       fmt.Errorf("%s: %s", payload.Error.Type, payload.Error.Message),
		}

	default:
		return nil, false, nil
	}
}

func (s *anthropicStream) decodeErr(err error) error {
	return &ProviderError{
		Provider:  s.provider,
		Status:    0,
		Retryable: !s.gotFirstChunk,
		Err:       fmt.Errorf("decode anthropic event: %w", err),
	}
}

func (s *anthropicStream) Usage() *Usage {
	return s.usage
}

func (s *anthropicStream) Close() error {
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
