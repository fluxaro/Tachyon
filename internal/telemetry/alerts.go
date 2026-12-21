package telemetry

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"
)

// AlertEvent describes a budget-threshold or circuit-breaker webhook alert.
type AlertEvent struct {
	Type           string    `json:"type"`
	Timestamp      time.Time `json:"timestamp"`
	KeyID          string    `json:"key_id,omitempty"`
	Provider       string    `json:"provider,omitempty"`
	ThresholdPct   int       `json:"threshold_pct,omitempty"`
	SpentMicroUSD  int64     `json:"spent_micro_usd,omitempty"`
	BudgetMicroUSD int64     `json:"budget_micro_usd,omitempty"`
	BreakerState   string    `json:"breaker_state,omitempty"`
	Trips          int       `json:"trips,omitempty"`
	Message        string    `json:"message"`
}

// AlertOptions configures an AlertDispatcher.
type AlertOptions struct {
	WebhookURL       string
	Format           string // "json" (default), "slack", "discord"
	BudgetThresholds []int
	Secret           string
	HTTPClient       *http.Client
	Logger           *slog.Logger
	Clock            func() time.Time
	QueueSize        int
}

// AlertDispatcher asynchronously delivers webhook alerts for budget thresholds
// and circuit breaker state transitions with per-event deduplication.
type AlertDispatcher struct {
	webhookURL string
	format     string
	thresholds []int
	secret     string
	client     *http.Client
	logger     *slog.Logger
	clock      func() time.Time

	ch     chan AlertEvent
	wg     sync.WaitGroup
	cancel context.CancelFunc

	mu            sync.Mutex
	closed        bool
	spentByKey    map[string]int64
	alertedBudget map[string]bool
	breakerStates map[string]int
}

// NewAlertDispatcher creates and starts an AlertDispatcher. Call Shutdown to
// drain queued alerts and stop the background worker.
func NewAlertDispatcher(ctx context.Context, opts AlertOptions) *AlertDispatcher {
	qSize := opts.QueueSize
	if qSize <= 0 {
		qSize = 256
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	thresholds := append([]int(nil), opts.BudgetThresholds...)
	if len(thresholds) == 0 {
		thresholds = []int{80, 100}
	}
	sort.Ints(thresholds)

	format := opts.Format
	if format == "" {
		format = "json"
	}

	ctx, cancel := context.WithCancel(ctx)
	d := &AlertDispatcher{
		webhookURL:    opts.WebhookURL,
		format:        format,
		thresholds:    thresholds,
		secret:        opts.Secret,
		client:        client,
		logger:        logger,
		clock:         clock,
		ch:            make(chan AlertEvent, qSize),
		cancel:        cancel,
		spentByKey:    make(map[string]int64),
		alertedBudget: make(map[string]bool),
		breakerStates: make(map[string]int),
	}
	d.wg.Add(1)
	go d.run(ctx)
	return d
}

// RecordSpend adds deltaMicro to keyID's tracked spend and emits budget
// threshold alerts when configured percentages of budgetMicro are reached.
func (d *AlertDispatcher) RecordSpend(keyID string, deltaMicro, budgetMicro int64) {
	if d == nil || d.webhookURL == "" || keyID == "" || budgetMicro <= 0 || deltaMicro <= 0 {
		return
	}
	d.mu.Lock()
	d.spentByKey[keyID] += deltaMicro
	spent := d.spentByKey[keyID]
	var toEmit []AlertEvent
	for _, pct := range d.thresholds {
		if pct <= 0 {
			continue
		}
		k := fmt.Sprintf("%s:%d", keyID, pct)
		if d.alertedBudget[k] {
			continue
		}
		// Integer check: spent * 100 >= budgetMicro * pct
		if spent >= (budgetMicro*int64(pct)+99)/100 {
			d.alertedBudget[k] = true
			toEmit = append(toEmit, AlertEvent{
				Type:           "budget_threshold",
				Timestamp:      d.clock().UTC(),
				KeyID:          keyID,
				ThresholdPct:   pct,
				SpentMicroUSD:  spent,
				BudgetMicroUSD: budgetMicro,
				Message:        fmt.Sprintf("virtual key %s reached %d%% of budget (%d / %d micro-USD)", keyID, pct, spent, budgetMicro),
			})
		}
	}
	d.mu.Unlock()

	for _, ev := range toEmit {
		d.enqueue(ev)
	}
}

// NotifyBudgetExhausted emits a 100% budget alert for keyID if not already sent.
func (d *AlertDispatcher) NotifyBudgetExhausted(keyID string, budgetMicro int64) {
	if d == nil || d.webhookURL == "" || keyID == "" || budgetMicro <= 0 {
		return
	}
	d.mu.Lock()
	k := fmt.Sprintf("%s:100", keyID)
	if d.alertedBudget[k] {
		d.mu.Unlock()
		return
	}
	d.alertedBudget[k] = true
	d.mu.Unlock()

	d.enqueue(AlertEvent{
		Type:           "budget_threshold",
		Timestamp:      d.clock().UTC(),
		KeyID:          keyID,
		ThresholdPct:   100,
		SpentMicroUSD:  budgetMicro,
		BudgetMicroUSD: budgetMicro,
		Message:        fmt.Sprintf("virtual key %s exhausted 100%% of budget (%d micro-USD)", keyID, budgetMicro),
	})
}

// NotifyBreakerState emits an alert when a provider circuit breaker transitions
// to Open (state=1) or recovers to Closed (state=0) from Open/HalfOpen.
func (d *AlertDispatcher) NotifyBreakerState(provider string, state, trips int) {
	if d == nil || d.webhookURL == "" || provider == "" {
		return
	}
	d.mu.Lock()
	prev, seen := d.breakerStates[provider]
	switch {
	case !seen:
		d.breakerStates[provider] = state
		if state != 1 {
			d.mu.Unlock()
			return
		}
	case prev == state:
		d.mu.Unlock()
		return
	default:
		d.breakerStates[provider] = state
	}
	d.mu.Unlock()

	switch state {
	case 1:
		d.enqueue(AlertEvent{
			Type:         "breaker_open",
			Timestamp:    d.clock().UTC(),
			Provider:     provider,
			BreakerState: "open",
			Trips:        trips,
			Message:      fmt.Sprintf("circuit breaker OPEN for provider %s (trips=%d)", provider, trips),
		})
	case 0:
		if seen && prev != 0 {
			d.enqueue(AlertEvent{
				Type:         "breaker_closed",
				Timestamp:    d.clock().UTC(),
				Provider:     provider,
				BreakerState: "closed",
				Trips:        trips,
				Message:      fmt.Sprintf("circuit breaker CLOSED (recovered) for provider %s", provider),
			})
		}
	}
}

func (d *AlertDispatcher) enqueue(ev AlertEvent) {
	d.mu.Lock()
	closed := d.closed
	d.mu.Unlock()
	if closed {
		return
	}
	select {
	case d.ch <- ev:
	default:
		d.logger.Warn("alert queue full, dropping alert", "type", ev.Type)
	}
}

func (d *AlertDispatcher) run(ctx context.Context) {
	defer d.wg.Done()
	for {
		select {
		case ev, ok := <-d.ch:
			if !ok {
				return
			}
			d.deliver(ctx, ev)
		case <-ctx.Done():
			for {
				select {
				case ev, ok := <-d.ch:
					if !ok {
						return
					}
					d.deliver(context.WithoutCancel(ctx), ev)
				default:
					return
				}
			}
		}
	}
}

func (d *AlertDispatcher) deliver(ctx context.Context, ev AlertEvent) {
	var body []byte
	var err error
	switch d.format {
	case "slack":
		body, err = json.Marshal(map[string]string{"text": ev.Message})
	case "discord":
		body, err = json.Marshal(map[string]string{"content": ev.Message})
	default:
		body, err = json.Marshal(ev)
	}
	if err != nil {
		return
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, d.webhookURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if d.secret != "" {
		mac := hmac.New(sha256.New, []byte(d.secret))
		mac.Write(body)
		req.Header.Set("X-Tachyon-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}

	resp, err := d.client.Do(req)
	if err != nil {
		d.logger.Warn("alert webhook failed", "type", ev.Type, "error", err)
		return
	}
	_ = resp.Body.Close()
}

// Shutdown drains pending alerts and stops the background worker.
func (d *AlertDispatcher) Shutdown(ctx context.Context) error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.ch)
	}
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		d.cancel()
		return nil
	case <-ctx.Done():
		d.cancel()
		return ctx.Err()
	}
}
