package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/telemetry"
)

// TelemetryEmitter enqueues completed request events asynchronously.
type TelemetryEmitter interface {
	Emit(ev telemetry.Event) bool
}

// Limiter defines the atomic rate/budget guard interface consumed by the gateway.
type Limiter interface {
	Reserve(ctx context.Context, p auth.Principal, estTokens int, estCostMicro int64) (limiter.Reservation, *limiter.Denial, error)
	Reconcile(ctx context.Context, r limiter.Reservation, actualTokens int, actualCostMicro int64) error
	Release(ctx context.Context, r limiter.Reservation) error
}

// Redactor defines the PII/secret redaction interface consumed by the gateway.
type Redactor interface {
	RedactMessages(msgs []provider.Message) ([]provider.Message, *privacy.Mapping)
	RedactStrings(inputs []string) ([]string, *privacy.Mapping)
	RedactWithMapping(text string, m *privacy.Mapping) string
}

type chatPipeline struct {
	srv            *Server
	req            *provider.ChatRequest
	publicModel    string
	routedModel    string
	targets        []Target
	principal      *auth.Principal
	hasPrincipal   bool
	estPromptToks  int
	resv           limiter.Reservation
	hasReservation bool
	mapping        *privacy.Mapping

	settleOnce     sync.Once
	committed      bool
	actualTarget   Target
	actualUsage    *provider.Usage
	producedChars  int
	usageEstimated bool
	requestID      string
	startTime      time.Time
	upstreamDur    time.Duration
	ttftMs         int
	failovers      int
	status         int
	l1Key          string
	l2Eligible     bool
	cacheStatus    string
	cacheHit       string
	auditPrompt    json.RawMessage
	auditResponse  json.RawMessage
}

func newChatPipeline(srv *Server, req *provider.ChatRequest, r *http.Request) *chatPipeline {
	return &chatPipeline{
		srv:         srv,
		req:         req,
		publicModel: req.Model,
		requestID:   RequestIDFromContext(r.Context()),
		startTime:   srv.clock(),
		status:      http.StatusOK,
	}
}

func (p *chatPipeline) authorizeAndInject(w http.ResponseWriter, r *http.Request) bool {
	_, span := telemetry.StartSpan(r.Context(), p.srv.tracer, "auth")
	defer span.End()

	if err := p.srv.applyPromptTemplate(r.Context(), p.req); err != nil {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_template", err.Error())
		return false
	}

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
	p.req.Messages = auth.InjectSystemPrompt(p.req.Messages, pr.SystemPrompt)
	return true
}

func (p *chatPipeline) resolvePlan(w http.ResponseWriter) bool {
	if p.srv.router == nil {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "model_not_found", fmt.Sprintf("model %q not found", p.req.Model))
		return false
	}
	planModel := p.req.Model
	if p.srv.smartRouter != nil {
		var lastUser string
		for i := len(p.req.Messages) - 1; i >= 0; i-- {
			if p.req.Messages[i].Role == "user" {
				lastUser = p.req.Messages[i].Content.Text()
				break
			}
		}
		routed := p.srv.smartRouter.Route(planModel, limiter.CountPromptTokens(p.req), lastUser)
		if routed != planModel {
			planModel = routed
			p.routedModel = routed
		}
	}
	targets, err := p.srv.router.Plan(planModel)
	if err != nil || len(targets) == 0 {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "model_not_found", fmt.Sprintf("model %q not found", p.req.Model))
		return false
	}
	p.targets = targets
	return true
}

func (p *chatPipeline) reserve(w http.ResponseWriter, r *http.Request) bool {
	if p.srv.limiter == nil || !p.hasPrincipal {
		return true
	}
	ctx, span := telemetry.StartSpan(r.Context(), p.srv.tracer, "limiter")
	defer span.End()

	p.estPromptToks = limiter.CountPromptTokens(p.req)
	estTotal := limiter.EstimateTokens(p.req)
	estOut := max(0, estTotal-p.estPromptToks)

	var maxInPrice, maxOutPrice int64
	limit := min(len(p.targets), p.srv.maxAttempts)
	for i := range limit {
		if p.targets[i].Prices.InputMicroUSD > maxInPrice {
			maxInPrice = p.targets[i].Prices.InputMicroUSD
		}
		if p.targets[i].Prices.OutputMicroUSD > maxOutPrice {
			maxOutPrice = p.targets[i].Prices.OutputMicroUSD
		}
	}
	estCost := limiter.EstimateCost(p.estPromptToks, estOut, maxInPrice, maxOutPrice)

	resv, denial, err := p.srv.limiter.Reserve(ctx, *p.principal, estTotal, estCost)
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

func writeRateLimitDenial(w http.ResponseWriter, pr *auth.Principal, d *limiter.Denial) {
	if d.RetryAfter > 0 {
		secs := int(d.RetryAfter.Seconds())
		if secs < 1 {
			secs = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(secs))
	}
	if pr.RPM > 0 {
		w.Header().Set("X-RateLimit-Limit-Requests", strconv.Itoa(pr.RPM))
	}
	if pr.TPM > 0 {
		w.Header().Set("X-RateLimit-Limit-Tokens", strconv.Itoa(pr.TPM))
	}
	w.Header().Set("X-RateLimit-Reason", d.Reason)
	WriteError(w, http.StatusTooManyRequests, ErrTypeRateLimit, d.Code, d.Message)
}

func (p *chatPipeline) checkGuardrails(w http.ResponseWriter, r *http.Request) bool {
	if p.srv.guardrails == nil {
		return true
	}
	res := p.srv.guardrails.CheckMessages(r.Context(), p.publicModel, p.req.Messages)
	if !res.Allowed {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "content_policy_violation", res.Reason)
		return false
	}
	return true
}

func (p *chatPipeline) redact(ctx context.Context) {
	if p.srv.redactor != nil {
		_, span := telemetry.StartSpan(ctx, p.srv.tracer, "privacy")
		p.req.Messages, p.mapping = p.srv.redactor.RedactMessages(p.req.Messages)
		span.End()
	}
	if p.hasPrincipal && p.principal.AuditEnabled {
		if b, err := json.Marshal(p.req); err == nil {
			p.auditPrompt = b
		}
	}
}

func (p *chatPipeline) settle(reqCtx context.Context) {
	p.settleOnce.Do(func() {
		if p.mapping != nil {
			p.mapping.Release()
		}
		// Detached context with 5s timeout ensures settlement completes even if
		// the client cancelled the request context or a panic occurred.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(reqCtx), 5*time.Second)
		defer cancel()

		if !p.committed {
			if p.srv.limiter != nil && p.hasReservation {
				_ = p.srv.limiter.Release(ctx, p.resv)
			}
			if p.cacheHit != "" {
				var keyID string
				if p.hasPrincipal {
					keyID = p.principal.KeyID
				}
				var inTok, outTok int
				if p.actualUsage != nil {
					inTok = p.actualUsage.PromptTokens
					outTok = p.actualUsage.CompletionTokens
				}
				totalDur := p.srv.clock().Sub(p.startTime)
				p.srv.metrics.ObserveRequest(p.publicModel, "cache", p.status, p.cacheHit, totalDur, 0, totalDur, inTok, outTok, 0)
				if p.srv.telemetry != nil {
					p.srv.telemetry.Emit(telemetry.Event{
						TS:               p.srv.clock().UTC(),
						RequestID:        p.requestID,
						KeyID:            keyID,
						Model:            p.publicModel,
						Provider:         "cache",
						UpstreamModel:    p.publicModel,
						Status:           p.status,
						Cache:            p.cacheHit,
						DurationMs:       int(totalDur.Milliseconds()),
						PromptTokens:     inTok,
						CompletionTokens: outTok,
						CostMicroUSD:     0,
						SpendMicroUSD:    0,
						Kind:             "primary",
						OutputChars:      p.producedChars,
					})
				}
			}
			return
		}

		var inTok, outTok int
		if p.actualUsage != nil {
			inTok = p.actualUsage.PromptTokens
			outTok = p.actualUsage.CompletionTokens
		} else {
			inTok = p.estPromptToks
			if inTok == 0 {
				inTok = limiter.CountPromptTokens(p.req)
			}
			outTok = (p.producedChars + 3) / 4
			p.usageEstimated = true
		}
		actualCost := limiter.EstimateCost(inTok, outTok, p.actualTarget.Prices.InputMicroUSD, p.actualTarget.Prices.OutputMicroUSD)
		if p.srv.limiter != nil && p.hasReservation {
			_ = p.srv.limiter.Reconcile(ctx, p.resv, inTok+outTok, actualCost)
		}

		totalDur := p.srv.clock().Sub(p.startTime)
		overhead := max(0, totalDur-p.upstreamDur)
		var provName string
		if p.actualTarget.Provider != nil {
			provName = p.actualTarget.Provider.Name()
		}
		p.srv.metrics.ObserveRequest(p.publicModel, provName, p.status, "none", totalDur, time.Duration(p.ttftMs)*time.Millisecond, overhead, inTok, outTok, actualCost)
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
				TS:               p.srv.clock().UTC(),
				RequestID:        p.requestID,
				KeyID:            keyID,
				Model:            p.publicModel,
				Provider:         provName,
				UpstreamModel:    p.actualTarget.UpstreamModel,
				Status:           p.status,
				Cache:            "none",
				Failovers:        p.failovers,
				TTFTMs:           p.ttftMs,
				DurationMs:       int(totalDur.Milliseconds()),
				PromptTokens:     inTok,
				CompletionTokens: outTok,
				CostMicroUSD:     actualCost,
				SpendMicroUSD:    actualCost,
				Kind:             "primary",
				OutputChars:      p.producedChars,
				AuditPrompt:      p.auditPrompt,
				AuditResponse:    p.auditResponse,
			})
		}
	})
}

type prependChunkStream struct {
	first *provider.Chunk
	rest  provider.Stream
}

func (s *prependChunkStream) Recv() (*provider.Chunk, error) {
	if s.first != nil {
		ch := s.first
		s.first = nil
		return ch, nil
	}
	return s.rest.Recv()
}

func (s *prependChunkStream) Usage() *provider.Usage { return s.rest.Usage() }
func (s *prependChunkStream) Close() error           { return s.rest.Close() }
