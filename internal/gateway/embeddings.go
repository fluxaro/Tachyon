package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/stream"
	"github.com/fluxaro/tachyon/internal/telemetry"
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

	var rawMap map[string]json.RawMessage
	_ = json.Unmarshal(bodyBytes, &rawMap)
	delete(rawMap, "model")
	delete(rawMap, "input")

	embedReq := provider.EmbedRequest{
		Model: wire.Model,
		Input: inputs,
		Extra: rawMap,
	}

	pipe := newEmbedPipeline(s, &embedReq, r)
	defer pipe.settle(r.Context())

	if !pipe.authorize(w, r) {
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

	meter := stream.NewMeter(s.clock)
	upStart := s.clock()
	resp, target, failovers, ok := s.executeEmbedFailover(w, r, pipe.targets, pipe.req)
	pipe.upstreamDur += s.clock().Sub(upStart)
	if !ok {
		return
	}

	if resp.Object == "" {
		resp.Object = "list"
	}
	resp.Model = wire.Model

	pipe.committed = true
	pipe.actualTarget = target
	pipe.actualUsage = resp.Usage
	pipe.failovers = failovers
	pipe.settle(r.Context())

	var promptTok int
	if resp.Usage != nil {
		promptTok = resp.Usage.PromptTokens
	}
	s.logger.Info("embeddings",
		"request_id", pipe.requestID,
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

type embedPipeline struct {
	srv            *Server
	req            *provider.EmbedRequest
	publicModel    string
	targets        []Target
	principal      *auth.Principal
	hasPrincipal   bool
	estPromptToks  int
	resv           limiter.Reservation
	hasReservation bool
	mapping        *privacy.Mapping

	settleOnce   sync.Once
	committed    bool
	actualTarget Target
	actualUsage  *provider.Usage
	requestID    string
	startTime    time.Time
	upstreamDur  time.Duration
	failovers    int
}

func newEmbedPipeline(srv *Server, req *provider.EmbedRequest, r *http.Request) *embedPipeline {
	return &embedPipeline{
		srv:         srv,
		req:         req,
		publicModel: req.Model,
		requestID:   RequestIDFromContext(r.Context()),
		startTime:   srv.clock(),
	}
}

func (p *embedPipeline) authorize(w http.ResponseWriter, r *http.Request) bool {
	_, span := telemetry.StartSpan(r.Context(), p.srv.tracer, "auth")
	defer span.End()

	pr, ok := PrincipalFromContext(r.Context())
	if !ok {
		return true
	}
	p.principal = pr
	p.hasPrincipal = true

	if p.srv.auth != nil {
		if err := p.srv.auth.AuthorizeModel(pr, p.req.Model); err != nil {
			WriteError(w, http.StatusForbidden, ErrTypeAuthentication, "model_not_allowed", fmt.Sprintf("model %q is not allowed for this API key", p.req.Model))
			return false
		}
	}
	return true
}

func (p *embedPipeline) resolvePlan(w http.ResponseWriter) bool {
	if p.srv.router == nil {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "model_not_found", fmt.Sprintf("model %q not found", p.req.Model))
		return false
	}
	targets, err := p.srv.router.Plan(p.req.Model)
	if err != nil || len(targets) == 0 {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "model_not_found", fmt.Sprintf("model %q not found", p.req.Model))
		return false
	}
	p.targets = targets
	return true
}

func (p *embedPipeline) reserve(w http.ResponseWriter, r *http.Request) bool {
	if p.srv.limiter == nil || !p.hasPrincipal {
		return true
	}
	ctx, span := telemetry.StartSpan(r.Context(), p.srv.tracer, "limiter")
	defer span.End()

	p.estPromptToks = limiter.CountEmbedTokens(p.req.Model, p.req.Input)
	var maxInPrice int64
	limit := min(len(p.targets), p.srv.maxAttempts)
	for i := range limit {
		if p.targets[i].Prices.InputMicroUSD > maxInPrice {
			maxInPrice = p.targets[i].Prices.InputMicroUSD
		}
	}
	estCost := limiter.EstimateCost(p.estPromptToks, 0, maxInPrice, 0)

	resv, denial, err := p.srv.limiter.Reserve(ctx, *p.principal, p.estPromptToks, estCost)
	if denial != nil {
		p.srv.metrics.RecordLimiterDenied(denial.Reason)
		if denial.Reason == "budget" && p.srv.alerts != nil {
			p.srv.alerts.NotifyBudgetExhausted(p.principal.KeyID, p.principal.BudgetMicroUSD)
		}
		writeRateLimitDenial(w, p.principal, denial)
		return false
	}
	if err != nil {
		WriteError(w, http.StatusServiceUnavailable, ErrTypeServer, "limiter_unavailable", "rate limiter temporarily unavailable")
		return false
	}

	p.resv = resv
	p.hasReservation = true
	return true
}

func (p *embedPipeline) checkGuardrails(w http.ResponseWriter, r *http.Request) bool {
	if p.srv.guardrails == nil {
		return true
	}
	res := p.srv.guardrails.CheckTexts(r.Context(), p.publicModel, p.req.Input)
	if !res.Allowed {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "content_policy_violation", res.Reason)
		return false
	}
	return true
}

func (p *embedPipeline) redact(ctx context.Context) {
	if p.srv.redactor == nil {
		return
	}
	_, span := telemetry.StartSpan(ctx, p.srv.tracer, "privacy")
	defer span.End()

	p.req.Input, p.mapping = p.srv.redactor.RedactStrings(p.req.Input)
	if len(p.req.Extra) > 0 {
		p.req.Extra = redactExtraMap(p.srv.redactor, p.req.Extra, p.mapping)
	}
}

func redactExtraMap(r Redactor, extra map[string]json.RawMessage, m *privacy.Mapping) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(extra))
	for k, raw := range extra {
		out[k] = redactExtraValue(r, raw, m)
	}
	return out
}

func redactExtraValue(r Redactor, raw json.RawMessage, m *privacy.Mapping) json.RawMessage {
	var val any
	if err := json.Unmarshal(raw, &val); err != nil {
		return raw
	}
	redacted, changed := redactAny(r, val, m)
	if !changed {
		return raw
	}
	b, err := json.Marshal(redacted)
	if err != nil {
		return raw
	}
	return b
}

func redactAny(r Redactor, val any, m *privacy.Mapping) (any, bool) {
	switch v := val.(type) {
	case string:
		red := r.RedactWithMapping(v, m)
		return red, red != v
	case []any:
		changed := false
		for i, item := range v {
			next, c := redactAny(r, item, m)
			if c {
				v[i] = next
				changed = true
			}
		}
		return v, changed
	case map[string]any:
		changed := false
		for k, item := range v {
			next, c := redactAny(r, item, m)
			if c {
				v[k] = next
				changed = true
			}
		}
		return v, changed
	default:
		return val, false
	}
}

func (p *embedPipeline) settle(reqCtx context.Context) {
	p.settleOnce.Do(func() {
		if p.mapping != nil {
			p.mapping.Release()
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(reqCtx), 5*time.Second)
		defer cancel()

		if !p.committed {
			if p.srv.limiter != nil && p.hasReservation {
				_ = p.srv.limiter.Release(ctx, p.resv)
			}
			return
		}

		inTok := p.estPromptToks
		if p.actualUsage != nil && p.actualUsage.PromptTokens > 0 {
			inTok = p.actualUsage.PromptTokens
		} else if inTok == 0 {
			inTok = limiter.CountEmbedTokens(p.req.Model, p.req.Input)
		}
		actualCost := limiter.EstimateCost(inTok, 0, p.actualTarget.Prices.InputMicroUSD, 0)
		if p.srv.limiter != nil && p.hasReservation {
			_ = p.srv.limiter.Reconcile(ctx, p.resv, inTok, actualCost)
		}

		totalDur := p.srv.clock().Sub(p.startTime)
		overhead := max(0, totalDur-p.upstreamDur)
		var provName string
		if p.actualTarget.Provider != nil {
			provName = p.actualTarget.Provider.Name()
		}
		p.srv.metrics.ObserveRequest(p.publicModel, provName, http.StatusOK, "none", totalDur, 0, overhead, inTok, 0, actualCost)
		p.srv.syncBreakerMetrics()
		if p.srv.alerts != nil && p.hasPrincipal {
			p.srv.alerts.RecordSpend(p.principal.KeyID, actualCost, p.principal.BudgetMicroUSD)
		}

		if p.srv.telemetry != nil && p.actualTarget.Provider != nil {
			keyID := ""
			if p.hasPrincipal {
				keyID = p.principal.KeyID
			}
			p.srv.telemetry.Emit(telemetry.Event{
				TS:            p.srv.clock().UTC(),
				RequestID:     p.requestID,
				KeyID:         keyID,
				Model:         p.publicModel,
				Provider:      provName,
				UpstreamModel: p.actualTarget.UpstreamModel,
				Status:        http.StatusOK,
				Cache:         "none",
				Failovers:     p.failovers,
				DurationMs:    int(totalDur.Milliseconds()),
				PromptTokens:  inTok,
				CostMicroUSD:  actualCost,
				SpendMicroUSD: actualCost,
				Kind:          "primary",
			})
		}
	})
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
