package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/stream"
)

type anthropicIngressReq struct {
	Model         string                 `json:"model"`
	MaxTokens     *int                   `json:"max_tokens,omitempty"`
	System        json.RawMessage        `json:"system,omitempty"`
	Messages      []anthropicIngressMsg  `json:"messages"`
	Stream        bool                   `json:"stream,omitempty"`
	Temperature   *float64               `json:"temperature,omitempty"`
	TopP          *float64               `json:"top_p,omitempty"`
	StopSequences []string               `json:"stop_sequences,omitempty"`
	Tools         []anthropicIngressTool `json:"tools,omitempty"`
	ToolChoice    json.RawMessage        `json:"tool_choice,omitempty"`
}

type anthropicIngressMsg struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type anthropicIngressBlock struct {
	Type      string              `json:"type"`
	Text      string              `json:"text,omitempty"`
	Source    *anthropicImgSource `json:"source,omitempty"`
	ID        string              `json:"id,omitempty"`
	Name      string              `json:"name,omitempty"`
	Input     json.RawMessage     `json:"input,omitempty"`
	ToolUseID string              `json:"tool_use_id,omitempty"`
	Content   json.RawMessage     `json:"content,omitempty"`
}

type anthropicImgSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

type anthropicIngressTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type anthropicIngressResp struct {
	ID           string                  `json:"id"`
	Type         string                  `json:"type"`
	Role         string                  `json:"role"`
	Model        string                  `json:"model"`
	Content      []anthropicIngressBlock `json:"content"`
	StopReason   string                  `json:"stop_reason"`
	StopSequence *string                 `json:"stop_sequence"`
	Usage        anthropicIngressUsage   `json:"usage"`
}

type anthropicIngressUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

func (s *Server) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	bodyBytes, err := readLimitedBody(r)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			WriteError(w, http.StatusRequestEntityTooLarge, ErrTypeInvalidRequest, "request_too_large", "request body exceeds maximum allowed size")
			return
		}
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", "failed to read request body")
		return
	}

	req, err := parseAnthropicMessagesRequest(bodyBytes)
	if err != nil {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", err.Error())
		return
	}

	pipe := newChatPipeline(s, req, r)
	defer pipe.settle(r.Context())

	if !pipe.authorizeAndInject(w, r) {
		return
	}
	if !pipe.resolvePlan(w) {
		return
	}
	if !pipe.reserve(w, r) {
		return
	}
	if !pipe.checkGuardrails(w, r) {
		return
	}
	pipe.redact(r.Context())
	if pipe.lookupCache(w, r) {
		return
	}

	if !req.Stream {
		s.runAnthropicNonStream(w, r, pipe)
		return
	}
	s.runAnthropicStream(w, r, pipe)
}

func parseAnthropicMessagesRequest(body []byte) (*provider.ChatRequest, error) {
	var in anthropicIngressReq
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, fmt.Errorf("invalid JSON request body: %w", err)
	}
	if in.Model == "" {
		return nil, errors.New("model is required")
	}
	if len(in.Messages) == 0 {
		return nil, errors.New("messages must not be empty")
	}

	var msgs []provider.Message
	if sysText := parseAnthropicSystem(in.System); sysText != "" {
		msgs = append(msgs, provider.Message{
			Role:    "system",
			Content: provider.NewTextContent(sysText),
		})
	}

	for _, m := range in.Messages {
		converted, err := convertAnthropicIngressMessage(m)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, converted...)
	}

	req := &provider.ChatRequest{
		Model:       in.Model,
		Messages:    msgs,
		Stream:      in.Stream,
		Temperature: in.Temperature,
		TopP:        in.TopP,
		MaxTokens:   in.MaxTokens,
	}
	if in.Stream {
		req.StreamOptions = &provider.StreamOptions{IncludeUsage: true}
	}
	if len(in.StopSequences) > 0 {
		b, _ := json.Marshal(in.StopSequences)
		req.Stop = b
	}
	if len(in.Tools) > 0 {
		req.Tools = convertAnthropicToolsToOpenAI(in.Tools)
	}
	if len(in.ToolChoice) > 0 {
		req.ToolChoice = convertAnthropicToolChoiceToOpenAI(in.ToolChoice)
	}
	return req, nil
}

func parseAnthropicSystem(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
		return ""
	}
	if trimmed[0] == '[' {
		var blocks []anthropicIngressBlock
		if err := json.Unmarshal(trimmed, &blocks); err == nil {
			var b strings.Builder
			for _, blk := range blocks {
				if blk.Text != "" {
					if b.Len() > 0 {
						b.WriteByte('\n')
					}
					b.WriteString(blk.Text)
				}
			}
			return b.String()
		}
	}
	return ""
}

func convertAnthropicIngressMessage(m anthropicIngressMsg) ([]provider.Message, error) {
	trimmed := bytes.TrimSpace(m.Content)
	if len(trimmed) == 0 {
		return []provider.Message{{Role: m.Role, Content: provider.NewTextContent("")}}, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, fmt.Errorf("invalid message content: %w", err)
		}
		return []provider.Message{{Role: m.Role, Content: provider.NewTextContent(s)}}, nil
	}
	if trimmed[0] != '[' {
		return nil, errors.New("message content must be string or array")
	}

	var blocks []anthropicIngressBlock
	if err := json.Unmarshal(trimmed, &blocks); err != nil {
		return nil, fmt.Errorf("invalid content blocks: %w", err)
	}

	var out []provider.Message
	var parts []provider.ContentPart
	var toolCalls []provider.ToolCall

	for _, blk := range blocks {
		switch blk.Type {
		case "text":
			parts = append(parts, provider.ContentPart{Type: "text", Text: blk.Text})
		case "image":
			if blk.Source != nil {
				url := blk.Source.URL
				if url == "" && blk.Source.Type == "base64" && blk.Source.Data != "" {
					mt := blk.Source.MediaType
					if mt == "" {
						mt = "image/png"
					}
					url = "data:" + mt + ";base64," + blk.Source.Data
				}
				if url != "" {
					parts = append(parts, provider.ContentPart{
						Type:     "image_url",
						ImageURL: &provider.ImageURL{URL: url},
					})
				}
			}
		case "tool_use":
			args := "{}"
			if len(blk.Input) > 0 {
				args = string(blk.Input)
			}
			toolCalls = append(toolCalls, provider.ToolCall{
				ID:   blk.ID,
				Type: "function",
				Function: provider.FunctionCall{
					Name:      blk.Name,
					Arguments: args,
				},
			})
		case "tool_result":
			out = append(out, provider.Message{
				Role:       "tool",
				ToolCallID: blk.ToolUseID,
				Content:    provider.NewTextContent(extractToolResultText(blk.Content)),
			})
		}
	}

	if len(parts) > 0 || len(toolCalls) > 0 {
		msg := provider.Message{Role: m.Role, ToolCalls: toolCalls}
		switch {
		case len(parts) == 1 && parts[0].Type == "text":
			msg.Content = provider.NewTextContent(parts[0].Text)
		case len(parts) > 0:
			msg.Content = provider.NewPartsContent(parts...)
		default:
			msg.Content = provider.NewTextContent("")
		}
		out = append(out, msg)
	}
	if len(out) == 0 {
		out = append(out, provider.Message{Role: m.Role, Content: provider.NewTextContent("")})
	}
	return out, nil
}

func extractToolResultText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	if trimmed[0] == '[' {
		var blocks []anthropicIngressBlock
		if err := json.Unmarshal(trimmed, &blocks); err == nil {
			var b strings.Builder
			for _, blk := range blocks {
				if blk.Text != "" {
					b.WriteString(blk.Text)
				}
			}
			return b.String()
		}
	}
	return string(trimmed)
}

func convertAnthropicToolsToOpenAI(tools []anthropicIngressTool) json.RawMessage {
	type oaiFn struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Parameters  json.RawMessage `json:"parameters,omitempty"`
	}
	type oaiTool struct {
		Type     string `json:"type"`
		Function oaiFn  `json:"function"`
	}
	out := make([]oaiTool, len(tools))
	for i, t := range tools {
		out[i] = oaiTool{
			Type: "function",
			Function: oaiFn{
				Name:        t.Name,
				Description: t.Description,
				Parameters:  t.InputSchema,
			},
		}
	}
	b, _ := json.Marshal(out)
	return b
}

func convertAnthropicToolChoiceToOpenAI(raw json.RawMessage) json.RawMessage {
	var tc struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &tc); err != nil {
		return raw
	}
	switch tc.Type {
	case "auto":
		return json.RawMessage(`"auto"`)
	case "any":
		return json.RawMessage(`"required"`)
	case "tool":
		b, _ := json.Marshal(map[string]any{
			"type":     "function",
			"function": map[string]string{"name": tc.Name},
		})
		return b
	default:
		return raw
	}
}

func (s *Server) runAnthropicNonStream(w http.ResponseWriter, r *http.Request, pipe *chatPipeline) {
	meter := stream.NewMeter(s.clock)
	upStart := s.clock()
	resp, target, failovers, ok := s.executeChatFailover(w, r, pipe.targets, pipe.req)
	pipe.upstreamDur += s.clock().Sub(upStart)
	if !ok {
		return
	}

	pipe.cacheWriteResponse(r.Context(), resp)
	resp = privacy.RehydrateResponse(resp, pipe.mapping)

	pipe.committed = true
	pipe.actualTarget = target
	pipe.actualUsage = resp.Usage
	pipe.failovers = failovers
	pipe.ttftMs = int(meter.Duration().Milliseconds())
	for _, c := range resp.Choices {
		pipe.producedChars += len(c.Message.Content.Text())
	}
	pipe.settle(r.Context())

	out := toAnthropicMessageResponse(resp, pipe.publicModel)
	setSuccessHeaders(w, target.Provider.Name(), failovers)
	if pipe.cacheStatus != "" {
		w.Header().Set(cache.HeaderCacheStatus, pipe.cacheStatus)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(out)
}

func toAnthropicMessageResponse(resp *provider.ChatResponse, publicModel string) anthropicIngressResp {
	id := resp.ID
	if id == "" {
		id = "msg_tachyon"
	}
	out := anthropicIngressResp{
		ID:         id,
		Type:       "message",
		Role:       "assistant",
		Model:      publicModel,
		StopReason: "end_turn",
	}
	if resp.Usage != nil {
		out.Usage = anthropicIngressUsage{
			InputTokens:  resp.Usage.PromptTokens,
			OutputTokens: resp.Usage.CompletionTokens,
		}
	}
	if len(resp.Choices) > 0 {
		c := resp.Choices[0]
		out.StopReason = mapOpenAIFinishToAnthropic(c.FinishReason)
		if txt := c.Message.Content.Text(); txt != "" {
			out.Content = append(out.Content, anthropicIngressBlock{Type: "text", Text: txt})
		}
		for _, tc := range c.Message.ToolCalls {
			input := json.RawMessage(`{}`)
			if tc.Function.Arguments != "" {
				input = json.RawMessage(tc.Function.Arguments)
			}
			out.Content = append(out.Content, anthropicIngressBlock{
				Type:  "tool_use",
				ID:    tc.ID,
				Name:  tc.Function.Name,
				Input: input,
			})
		}
	}
	if len(out.Content) == 0 {
		out.Content = []anthropicIngressBlock{{Type: "text", Text: ""}}
	}
	return out
}

func mapOpenAIFinishToAnthropic(reason *string) string {
	if reason == nil {
		return "end_turn"
	}
	switch *reason {
	case "length":
		return "max_tokens"
	case "tool_calls":
		return "tool_use"
	case "stop", "":
		return "end_turn"
	default:
		return *reason
	}
}

func (s *Server) runAnthropicStream(w http.ResponseWriter, r *http.Request, pipe *chatPipeline) {
	meter := stream.NewMeter(s.clock)
	upStart := s.clock()
	cs, ok := s.executeStreamFailover(w, r, pipe.targets, pipe.req)
	if !ok {
		pipe.upstreamDur += s.clock().Sub(upStart)
		return
	}
	defer func() { _ = cs.stream.Close() }()

	pipe.committed = true
	pipe.actualTarget = cs.target
	pipe.failovers = cs.failovers

	meter.MarkFirstContent()
	pipe.ttftMs = int(meter.TTFT().Milliseconds())
	pipe.upstreamDur += s.clock().Sub(upStart)
	setSuccessHeaders(w, cs.target.Provider.Name(), cs.failovers)
	sw := stream.NewWriter(w)

	msgID := cs.firstChunk.ID
	if msgID == "" {
		msgID = "msg_tachyon"
	}
	startPayload, _ := json.Marshal(map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id":            msgID,
			"type":          "message",
			"role":          "assistant",
			"model":         pipe.publicModel,
			"content":       []any{},
			"stop_reason":   nil,
			"stop_sequence": nil,
			"usage":         map[string]int{"input_tokens": 0, "output_tokens": 0},
		},
	})
	_ = sw.WriteEvent("message_start", startPayload)

	textOpen := false
	blockIdx := 0
	toolBlockIdx := make(map[int]int)
	stopReason := "end_turn"

	wrapped := pipe.wrapStreamForCache(r.Context(), cs.firstChunk, cs.stream)
	for {
		ch, err := wrapped.Recv()
		if errors.Is(err, io.EOF) {
			cs.permit.Done(nil)
			break
		}
		if err != nil {
			cs.permit.Done(err)
			pipe.actualUsage = wrapped.Usage()
			pipe.settle(r.Context())
			return
		}
		for _, c := range ch.Choices {
			if c.FinishReason != nil {
				stopReason = mapOpenAIFinishToAnthropic(c.FinishReason)
			}
			if c.Delta.Content != "" {
				pipe.producedChars += len(c.Delta.Content)
				if !textOpen {
					bStart, _ := json.Marshal(map[string]any{
						"type":          "content_block_start",
						"index":         blockIdx,
						"content_block": map[string]string{"type": "text", "text": ""},
					})
					_ = sw.WriteEvent("content_block_start", bStart)
					textOpen = true
				}
				bDelta, _ := json.Marshal(map[string]any{
					"type":  "content_block_delta",
					"index": blockIdx,
					"delta": map[string]string{"type": "text_delta", "text": c.Delta.Content},
				})
				_ = sw.WriteEvent("content_block_delta", bDelta)
			}
			for _, tc := range c.Delta.ToolCalls {
				if textOpen {
					bStop, _ := json.Marshal(map[string]any{"type": "content_block_stop", "index": blockIdx})
					_ = sw.WriteEvent("content_block_stop", bStop)
					blockIdx++
					textOpen = false
				}
				tcKey := 0
				if tc.Index != nil {
					tcKey = *tc.Index
				}
				idx, exists := toolBlockIdx[tcKey]
				if !exists {
					idx = blockIdx
					blockIdx++
					toolBlockIdx[tcKey] = idx
					bStart, _ := json.Marshal(map[string]any{
						"type":  "content_block_start",
						"index": idx,
						"content_block": map[string]any{
							"type":  "tool_use",
							"id":    tc.ID,
							"name":  tc.Function.Name,
							"input": map[string]any{},
						},
					})
					_ = sw.WriteEvent("content_block_start", bStart)
				}
				if tc.Function.Arguments != "" {
					bDelta, _ := json.Marshal(map[string]any{
						"type":  "content_block_delta",
						"index": idx,
						"delta": map[string]string{"type": "input_json_delta", "partial_json": tc.Function.Arguments},
					})
					_ = sw.WriteEvent("content_block_delta", bDelta)
				}
			}
		}
	}

	if textOpen {
		bStop, _ := json.Marshal(map[string]any{"type": "content_block_stop", "index": blockIdx})
		_ = sw.WriteEvent("content_block_stop", bStop)
	}
	for _, idx := range toolBlockIdx {
		bStop, _ := json.Marshal(map[string]any{"type": "content_block_stop", "index": idx})
		_ = sw.WriteEvent("content_block_stop", bStop)
	}

	pipe.actualUsage = wrapped.Usage()
	pipe.settle(r.Context())

	outTok := 0
	if pipe.actualUsage != nil {
		outTok = pipe.actualUsage.CompletionTokens
	}
	mDelta, _ := json.Marshal(map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": stopReason, "stop_sequence": nil},
		"usage": map[string]int{"output_tokens": outTok},
	})
	_ = sw.WriteEvent("message_delta", mDelta)
	_ = sw.WriteEvent("message_stop", []byte(`{"type":"message_stop"}`))
}
