package gateway

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
)

// Limiter defines the atomic rate/budget guard interface consumed by the gateway.
type Limiter interface {
	Reserve(ctx context.Context, p auth.Principal, estTokens int, estCostMicro int64) (limiter.Reservation, *limiter.Denial, error)
	Reconcile(ctx context.Context, r limiter.Reservation, actualTokens int, actualCostMicro int64) error
	Release(ctx context.Context, r limiter.Reservation) error
}

// Redactor defines the PII/secret redaction interface consumed by the gateway.
type Redactor interface {
	RedactMessages(msgs []provider.Message) ([]provider.Message, *privacy.Mapping)
}

type chatPipeline struct {
	srv            *Server
	req            *provider.ChatRequest
	publicModel    string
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
}

func newChatPipeline(srv *Server, req *provider.ChatRequest) *chatPipeline {
	return &chatPipeline{
		srv:         srv,
		req:         req,
		publicModel: req.Model,
	}
}

func (p *chatPipeline) authorizeAndInject(w http.ResponseWriter, r *http.Request) bool {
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
	targets, err := p.srv.router.Plan(p.req.Model)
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

	resv, denial, err := p.srv.limiter.Reserve(r.Context(), *p.principal, estTotal, estCost)
	if denial != nil {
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

func (p *chatPipeline) redact() {
	if p.srv.redactor == nil {
		return
	}
	p.req.Messages, p.mapping = p.srv.redactor.RedactMessages(p.req.Messages)
}

func (p *chatPipeline) settle(reqCtx context.Context) {
	p.settleOnce.Do(func() {
		if p.mapping != nil {
			p.mapping.Release()
		}
		if p.srv.limiter == nil || !p.hasReservation {
			return
		}
		// Detached context with 5s timeout ensures settlement completes even if
		// the client cancelled the request context or a panic occurred.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(reqCtx), 5*time.Second)
		defer cancel()

		if !p.committed {
			_ = p.srv.limiter.Release(ctx, p.resv)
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
		_ = p.srv.limiter.Reconcile(ctx, p.resv, inTok+outTok, actualCost)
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

func wrapRehydratedStream(first *provider.Chunk, rest provider.Stream, m *privacy.Mapping) provider.Stream {
	combined := &prependChunkStream{first: first, rest: rest}
	if m == nil || m.Len() == 0 {
		return combined
	}
	return privacy.WrapStream(combined, m)
}
