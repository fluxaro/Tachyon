package router

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fluxaro/tachyon/internal/provider"
)

const (
	defaultShadowMaxConcurrent = 8
	defaultShadowTimeout       = 60 * time.Second
)

// ShadowTarget describes the shadow upstream destination for a model alias.
type ShadowTarget struct {
	Provider      provider.Provider
	UpstreamModel string
	Percent       float64
	Prices        Prices
}

// ShadowResult captures the outcome of a shadow request for telemetry.
type ShadowResult struct {
	RequestID        string
	PrimaryProvider  string
	PrimaryModel     string
	ShadowProvider   string
	ShadowModel      string
	DurationMs       int
	OutputChars      int
	PromptTokens     int
	CompletionTokens int
	CostMicroUSD     int64
	Error            string
}

// ShadowParams holds the inputs for a single shadow attempt.
type ShadowParams struct {
	RequestID       string
	PrimaryProvider string
	PrimaryModel    string
	Target          ShadowTarget
	Req             *provider.ChatRequest
	NoShadow        bool
}

// ShadowOptions configures a ShadowRunner.
type ShadowOptions struct {
	MaxConcurrent int
	Timeout       time.Duration
	Rand          Rand
	Clock         func() time.Time
	OnResult      func(ShadowResult)
}

// ShadowRunner asynchronously mirrors a sampled subset of committed primary
// requests to a shadow provider using a bounded semaphore.
type ShadowRunner struct {
	sem        chan struct{}
	timeout    time.Duration
	rng        Rand
	clock      func() time.Time
	onResult   func(ShadowResult)
	baseCtx    context.Context
	baseCancel context.CancelFunc
	closed     atomic.Bool
	skipped    atomic.Int64
	wg         sync.WaitGroup
}

// NewShadowRunner creates a ShadowRunner. Call Close(ctx) during shutdown.
func NewShadowRunner(opts ShadowOptions) *ShadowRunner {
	maxConc := opts.MaxConcurrent
	if maxConc <= 0 {
		maxConc = defaultShadowMaxConcurrent
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultShadowTimeout
	}
	rng := opts.Rand
	if rng == nil {
		rng = defaultRand{}
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &ShadowRunner{
		sem:        make(chan struct{}, maxConc),
		timeout:    timeout,
		rng:        rng,
		clock:      clock,
		onResult:   opts.OnResult,
		baseCtx:    ctx,
		baseCancel: cancel,
	}
}

// Skipped returns the number of shadow requests skipped due to full semaphore.
func (r *ShadowRunner) Skipped() int64 {
	return r.skipped.Load()
}

// ShouldSkipMetadata reports whether virtual_keys.metadata sets no_shadow=true.
func ShouldSkipMetadata(metadata json.RawMessage) bool {
	if len(metadata) == 0 {
		return false
	}
	var m struct {
		NoShadow bool `json:"no_shadow"`
	}
	return json.Unmarshal(metadata, &m) == nil && m.NoShadow
}

// MaybeFire samples and asynchronously dispatches a non-blocking shadow call
// for an already-committed, already-redacted request.
func (r *ShadowRunner) MaybeFire(params ShadowParams) {
	if r == nil || r.closed.Load() || params.NoShadow || params.Req == nil {
		return
	}
	if len(params.Req.Tools) > 0 || params.Target.Provider == nil || params.Target.Percent <= 0 {
		return
	}
	if params.Target.Percent < 100 && r.rng.Float64()*100 >= params.Target.Percent {
		return
	}

	select {
	case r.sem <- struct{}{}:
	default:
		r.skipped.Add(1)
		return
	}

	shadowReq := *params.Req
	shadowReq.Model = params.Target.UpstreamModel
	shadowReq.Stream = false
	shadowReq.StreamOptions = nil

	r.wg.Add(1)
	go func() {
		defer func() {
			<-r.sem
			r.wg.Done()
		}()

		ctx, cancel := context.WithTimeout(r.baseCtx, r.timeout)
		defer cancel()

		start := r.clock()
		resp, err := params.Target.Provider.Chat(ctx, &shadowReq)
		durMs := int(r.clock().Sub(start).Milliseconds())

		res := ShadowResult{
			RequestID:       params.RequestID,
			PrimaryProvider: params.PrimaryProvider,
			PrimaryModel:    params.PrimaryModel,
			ShadowProvider:  params.Target.Provider.Name(),
			ShadowModel:     params.Target.UpstreamModel,
			DurationMs:      durMs,
		}
		if err != nil {
			res.Error = err.Error()
		} else if resp != nil {
			for _, c := range resp.Choices {
				res.OutputChars += len(c.Message.Content.Text())
			}
			if resp.Usage != nil {
				res.PromptTokens = resp.Usage.PromptTokens
				res.CompletionTokens = resp.Usage.CompletionTokens
				res.CostMicroUSD = calcMicroCost(resp.Usage.PromptTokens, resp.Usage.CompletionTokens, params.Target.Prices)
			}
		}
		if r.onResult != nil {
			r.onResult(res)
		}
	}()
}

// Close stops accepting new shadow requests and waits for in-flight mirrors up
// to ctx.Done(), cancelling any remaining mirrors if the deadline expires.
func (r *ShadowRunner) Close(ctx context.Context) {
	if r == nil {
		return
	}
	r.closed.Store(true)

	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		r.baseCancel()
	case <-ctx.Done():
		r.baseCancel()
		<-done
	}
}

func calcMicroCost(inTok, outTok int, prices Prices) int64 {
	return (int64(inTok)*prices.InputMicroUSD+999_999)/1_000_000 +
		(int64(outTok)*prices.OutputMicroUSD+999_999)/1_000_000
}
