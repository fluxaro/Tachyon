package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/stream"
)

func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	var req provider.ChatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			WriteError(w, http.StatusRequestEntityTooLarge, ErrTypeInvalidRequest, "request_too_large", "request body exceeds maximum allowed size")
			return
		}
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_json", "invalid JSON request body")
		return
	}

	if req.Model == "" {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", "model is required")
		return
	}
	if len(req.Messages) == 0 {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", "messages must not be empty")
		return
	}

	pipe := newChatPipeline(s, &req)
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
	pipe.redact()

	if !req.Stream {
		s.runNonStreamPipeline(w, r, pipe)
		return
	}
	s.runStreamPipeline(w, r, pipe)
}

func (s *Server) runNonStreamPipeline(w http.ResponseWriter, r *http.Request, pipe *chatPipeline) {
	meter := stream.NewMeter(s.clock)
	resp, target, failovers, ok := s.executeChatFailover(w, r, pipe.targets, pipe.req)
	if !ok {
		return
	}

	resp = privacy.RehydrateResponse(resp, pipe.mapping)
	resp.Model = pipe.publicModel

	pipe.committed = true
	pipe.actualTarget = target
	pipe.actualUsage = resp.Usage
	for _, c := range resp.Choices {
		pipe.producedChars += len(c.Message.Content.Text())
	}
	pipe.settle(r.Context())

	var promptTok, compTok int
	if resp.Usage != nil {
		promptTok = resp.Usage.PromptTokens
		compTok = resp.Usage.CompletionTokens
	}
	s.logger.Info("chat completion",
		"request_id", RequestIDFromContext(r.Context()),
		"model", pipe.publicModel,
		"provider", target.Provider.Name(),
		"ttft_ms", meter.Duration().Milliseconds(),
		"duration_ms", meter.Duration().Milliseconds(),
		"prompt_tokens", promptTok,
		"completion_tokens", compTok,
		"usage_estimated", pipe.usageEstimated,
		"status", http.StatusOK,
	)

	setSuccessHeaders(w, target.Provider.Name(), failovers)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) runStreamPipeline(w http.ResponseWriter, r *http.Request, pipe *chatPipeline) {
	clientIncludeUsage := pipe.req.StreamOptions != nil && pipe.req.StreamOptions.IncludeUsage
	meter := stream.NewMeter(s.clock)

	cs, ok := s.executeStreamFailover(w, r, pipe.targets, pipe.req)
	if !ok {
		return
	}
	defer func() { _ = cs.stream.Close() }()

	pipe.committed = true
	pipe.actualTarget = cs.target

	meter.MarkFirstContent()
	setSuccessHeaders(w, cs.target.Provider.Name(), cs.failovers)
	sw := stream.NewWriter(w)

	wrapped := wrapRehydratedStream(cs.firstChunk, cs.stream, pipe.mapping)
	for {
		ch, err := wrapped.Recv()
		if errors.Is(err, io.EOF) {
			cs.permit.Done(nil)
			_ = sw.WriteDone()
			break
		}
		if err != nil {
			if r.Context().Err() != nil {
				cs.permit.Done(nil)
				s.logStreamAbort(r, pipe.publicModel, cs.target.Provider.Name(), meter, r.Context().Err())
				pipe.actualUsage = wrapped.Usage()
				pipe.settle(r.Context())
				return
			}
			cs.permit.Done(err)
			s.writeSSEError(sw, err)
			_ = sw.WriteDone()
			s.logStreamAbort(r, pipe.publicModel, cs.target.Provider.Name(), meter, err)
			pipe.actualUsage = wrapped.Usage()
			pipe.settle(r.Context())
			return
		}

		for _, c := range ch.Choices {
			pipe.producedChars += len(c.Delta.Content)
		}
		if !clientIncludeUsage && len(ch.Choices) == 0 && ch.Usage != nil {
			continue
		}
		if err := writeChunkSSE(sw, ch, pipe.publicModel, clientIncludeUsage, meter); err != nil {
			cs.permit.Done(nil)
			s.logStreamAbort(r, pipe.publicModel, cs.target.Provider.Name(), meter, err)
			pipe.actualUsage = wrapped.Usage()
			pipe.settle(r.Context())
			return
		}
	}

	pipe.actualUsage = wrapped.Usage()
	pipe.settle(r.Context())

	var promptTok, compTok int
	if u := pipe.actualUsage; u != nil {
		promptTok = u.PromptTokens
		compTok = u.CompletionTokens
	}
	s.logger.Info("chat completion",
		"request_id", RequestIDFromContext(r.Context()),
		"model", pipe.publicModel,
		"provider", cs.target.Provider.Name(),
		"ttft_ms", meter.TTFT().Milliseconds(),
		"duration_ms", meter.Duration().Milliseconds(),
		"prompt_tokens", promptTok,
		"completion_tokens", compTok,
		"usage_estimated", pipe.usageEstimated,
		"status", http.StatusOK,
	)
}

func jsonMarshalChunk(ch *provider.Chunk) ([]byte, error) {
	return json.Marshal(ch)
}

func (s *Server) writeSSEError(sw *stream.Writer, err error) {
	payload, _ := json.Marshal(apiErrorEnvelope{
		Error: apiErrorBody{
			Message: err.Error(),
			Type:    ErrTypeUpstream,
			Code:    "upstream_error",
		},
	})
	_ = sw.WriteData(payload)
}

func (s *Server) logStreamAbort(r *http.Request, model, prov string, meter *stream.Meter, err error) {
	s.logger.Warn("chat stream aborted",
		"request_id", RequestIDFromContext(r.Context()),
		"model", model,
		"provider", prov,
		"ttft_ms", meter.TTFT().Milliseconds(),
		"duration_ms", meter.Duration().Milliseconds(),
		"error", err.Error(),
	)
}

func (s *Server) writeProviderError(w http.ResponseWriter, err error) {
	var pe *provider.ProviderError
	if errors.As(err, &pe) {
		if !pe.Retryable && pe.Status >= 400 && pe.Status < 500 {
			errType := ErrTypeInvalidRequest
			if pe.Status == http.StatusUnauthorized || pe.Status == http.StatusForbidden {
				errType = ErrTypeAuthentication
			}
			msg := http.StatusText(pe.Status)
			if pe.Err != nil {
				msg = pe.Err.Error()
			}
			WriteError(w, pe.Status, errType, "provider_error", msg)
			return
		}
		status := http.StatusBadGateway
		if pe.Status == http.StatusServiceUnavailable || pe.Status == http.StatusGatewayTimeout {
			status = pe.Status
		}
		WriteError(w, status, ErrTypeUpstream, "upstream_error", "upstream provider unavailable")
		return
	}
	WriteError(w, http.StatusBadGateway, ErrTypeUpstream, "upstream_error", "upstream provider error")
}
