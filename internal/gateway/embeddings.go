package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/stream"
)

const (
	defaultMaxEmbedInputs = 256
	defaultMaxEmbedChars  = 1_000_000
)

type embedWireRequest struct {
	Model string          `json:"model"`
	Input json.RawMessage `json:"input"`
}

func (s *Server) handleEmbeddings(w http.ResponseWriter, r *http.Request) {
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

	var wire embedWireRequest
	if err := json.Unmarshal(bodyBytes, &wire); err != nil {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_json", "invalid JSON request body")
		return
	}
	if wire.Model == "" {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", "model is required")
		return
	}

	inputs, err := parseEmbedInput(wire.Input)
	if err != nil {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", err.Error())
		return
	}
	if len(inputs) > defaultMaxEmbedInputs {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", fmt.Sprintf("input batch size %d exceeds max %d", len(inputs), defaultMaxEmbedInputs))
		return
	}
	totalChars := 0
	for _, in := range inputs {
		totalChars += len(in)
	}
	if totalChars > defaultMaxEmbedChars {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", fmt.Sprintf("total input characters %d exceeds max %d", totalChars, defaultMaxEmbedChars))
		return
	}

	if p, ok := PrincipalFromContext(r.Context()); ok {
		if err := s.auth.AuthorizeModel(p, wire.Model); err != nil {
			WriteError(w, http.StatusForbidden, ErrTypeAuthentication, "model_not_allowed", fmt.Sprintf("model %q is not allowed for this API key", wire.Model))
			return
		}
	}

	if s.router == nil {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "model_not_found", fmt.Sprintf("model %q not found", wire.Model))
		return
	}
	targets, err := s.router.Plan(wire.Model)
	if err != nil || len(targets) == 0 {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "model_not_found", fmt.Sprintf("model %q not found", wire.Model))
		return
	}

	var rawMap map[string]json.RawMessage
	_ = json.Unmarshal(bodyBytes, &rawMap)
	delete(rawMap, "model")
	delete(rawMap, "input")

	embedReq := provider.EmbedRequest{
		Model: wire.Model,
		Input: inputs,
		Extra: rawMap,
	}

	meter := stream.NewMeter(s.clock)
	resp, target, failovers, ok := s.executeEmbedFailover(w, r, targets, &embedReq)
	if !ok {
		return
	}

	if resp.Object == "" {
		resp.Object = "list"
	}
	resp.Model = wire.Model

	var promptTok int
	if resp.Usage != nil {
		promptTok = resp.Usage.PromptTokens
	}
	s.logger.Info("embeddings",
		"request_id", RequestIDFromContext(r.Context()),
		"model", wire.Model,
		"provider", target.Provider.Name(),
		"duration_ms", meter.Duration().Milliseconds(),
		"prompt_tokens", promptTok,
		"status", http.StatusOK,
	)

	setSuccessHeaders(w, target.Provider.Name(), failovers)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func readLimitedBody(r *http.Request) ([]byte, error) {
	var buf bytes.Buffer
	_, err := buf.ReadFrom(r.Body)
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func parseEmbedInput(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, errors.New("input is required")
	}
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, errors.New("invalid string input")
		}
		if s == "" {
			return nil, errors.New("input must not be empty")
		}
		return []string{s}, nil
	case '[':
		var arr []string
		if err := json.Unmarshal(trimmed, &arr); err != nil {
			return nil, errors.New("input must be a string or array of strings (token arrays are not supported)")
		}
		if len(arr) == 0 {
			return nil, errors.New("input array must not be empty")
		}
		return arr, nil
	default:
		return nil, errors.New("input must be a string or array of strings")
	}
}

func (s *Server) executeEmbedFailover(
	w http.ResponseWriter,
	r *http.Request,
	targets []Target,
	req *provider.EmbedRequest,
) (*provider.EmbedResponse, Target, int, bool) {
	ctx := r.Context()
	maxAttempts := min(len(targets), s.maxAttempts)
	tried := make([]string, 0, maxAttempts)
	var lastErr error

	for i := 0; i < len(targets) && len(tried) < maxAttempts; i++ {
		if ctx.Err() != nil {
			return nil, Target{}, 0, false
		}

		target := targets[i]
		permit, ok := s.allowAttempt(target.Provider.Name())
		if !ok {
			continue
		}

		attemptReq := *req
		attemptReq.Model = target.UpstreamModel

		resp, err := target.Provider.Embed(ctx, &attemptReq)
		if err == nil {
			permit.Done(nil)
			return resp, target, len(tried), true
		}

		if ctx.Err() != nil {
			return nil, Target{}, 0, false
		}

		permit.Done(err)
		if !provider.IsRetryable(err) {
			s.writeProviderError(w, err)
			return nil, Target{}, 0, false
		}

		lastErr = err
		tried = append(tried, target.Provider.Name())
		s.logFailover(ctx, target.Provider.Name(), nextProviderName(targets, i), err)
	}

	s.writeAllFailedError(w, tried, lastErr)
	return nil, Target{}, 0, false
}
