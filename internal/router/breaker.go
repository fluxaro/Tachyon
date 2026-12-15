package router

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fluxaro/tachyon/internal/provider"
)

// Circuit breaker states.
const (
	StateClosed   = 0
	StateOpen     = 1
	StateHalfOpen = 2
)

// BreakerConfig configures a three-state per-provider circuit breaker.
type BreakerConfig struct {
	Buckets          int
	BucketDuration   time.Duration
	MinRequests      int
	Threshold        float64
	ConsecutiveLimit int
	BaseCooldown     time.Duration
	MaxCooldown      time.Duration
	HalfOpenProbes   int
	ProbesToClose    int
	Clock            func() time.Time
	Rand             Rand
}

func (c BreakerConfig) withDefaults() BreakerConfig {
	if c.Buckets <= 0 {
		c.Buckets = 10
	}
	if c.BucketDuration <= 0 {
		c.BucketDuration = 3 * time.Second
	}
	if c.MinRequests <= 0 {
		c.MinRequests = 10
	}
	if c.Threshold <= 0 {
		c.Threshold = 0.5
	}
	if c.ConsecutiveLimit <= 0 {
		c.ConsecutiveLimit = 5
	}
	if c.BaseCooldown <= 0 {
		c.BaseCooldown = 5 * time.Second
	}
	if c.MaxCooldown <= 0 {
		c.MaxCooldown = 120 * time.Second
	}
	if c.HalfOpenProbes <= 0 {
		c.HalfOpenProbes = 1
	}
	if c.ProbesToClose <= 0 {
		c.ProbesToClose = 2
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	if c.Rand == nil {
		c.Rand = defaultRand{}
	}
	return c
}

type bucket struct {
	epoch     int64
	successes int
	failures  int
}

// BreakerSnapshot is a point-in-time view of a Breaker for metrics and admin UI.
type BreakerSnapshot struct {
	Name                string    `json:"name"`
	State               int       `json:"state"`
	Successes           int       `json:"successes"`
	Failures            int       `json:"failures"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	Trips               int       `json:"trips"`
	LastFailure         time.Time `json:"last_failure,omitempty"`
	NextRetryAt         time.Time `json:"next_retry_at,omitempty"`
}

// Permit represents an admitted attempt from Breaker.Allow.
// Callers must invoke Done(err) exactly once when the attempt finishes.
type Permit struct {
	breaker  *Breaker
	halfOpen bool
	done     atomic.Bool
}

// Done records the outcome of the attempt. Calling Done more than once is a no-op.
func (p *Permit) Done(err error) {
	if p == nil || p.breaker == nil {
		return
	}
	if p.done.Swap(true) {
		return
	}
	p.breaker.record(p.halfOpen, isBreakerFailure(err))
}

// isBreakerFailure classifies errors: only retryable ProviderErrors (including
// ErrTTFTTimeout, 429, 5xx, connection errors) count as health failures.
// Non-retryable 4xx client errors count as health successes.
func isBreakerFailure(err error) bool {
	if err == nil {
		return false
	}
	var pe *provider.ProviderError
	if errors.As(err, &pe) {
		return pe.Retryable
	}
	return false
}

// Breaker is a three-state (Closed, Open, Half-Open) circuit breaker.
type Breaker struct {
	name string
	cfg  BreakerConfig

	stateAtom atomic.Int32

	mu                  sync.Mutex
	state               int
	buckets             []bucket
	consecutiveFailures int
	trips               int
	lastFailure         time.Time
	nextRetryAt         time.Time
	inFlightProbes      int
	probeSuccesses      int
}

// NewBreaker creates a new Breaker in the Closed state.
func NewBreaker(name string, cfg BreakerConfig) *Breaker {
	cfg = cfg.withDefaults()
	return &Breaker{
		name:    name,
		cfg:     cfg,
		buckets: make([]bucket, cfg.Buckets),
	}
}

// State returns the current breaker state (0=closed, 1=open, 2=half-open).
func (b *Breaker) State() int {
	return int(b.stateAtom.Load())
}

// Allow checks whether an attempt may proceed and returns a Permit if allowed.
func (b *Breaker) Allow() (*Permit, bool) {
	now := b.cfg.Clock()

	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return &Permit{breaker: b}, true

	case StateOpen:
		if now.Before(b.nextRetryAt) {
			return nil, false
		}
		b.setStateLocked(StateHalfOpen)
		b.inFlightProbes = 1
		b.probeSuccesses = 0
		return &Permit{breaker: b, halfOpen: true}, true

	case StateHalfOpen:
		if b.inFlightProbes >= b.cfg.HalfOpenProbes {
			return nil, false
		}
		b.inFlightProbes++
		return &Permit{breaker: b, halfOpen: true}, true

	default:
		return nil, false
	}
}

func (b *Breaker) record(halfOpen, failed bool) {
	now := b.cfg.Clock()

	b.mu.Lock()
	defer b.mu.Unlock()

	if halfOpen {
		if b.inFlightProbes > 0 {
			b.inFlightProbes--
		}
		if b.state != StateHalfOpen {
			return
		}
		if failed {
			b.trips++
			b.lastFailure = now
			b.probeSuccesses = 0
			b.nextRetryAt = now.Add(b.jitteredCooldownLocked())
			b.setStateLocked(StateOpen)
			return
		}
		b.probeSuccesses++
		if b.probeSuccesses >= b.cfg.ProbesToClose {
			b.trips = 0
			b.consecutiveFailures = 0
			b.probeSuccesses = 0
			b.inFlightProbes = 0
			b.clearBucketsLocked()
			b.setStateLocked(StateClosed)
		}
		return
	}

	if b.state != StateClosed {
		return
	}

	b.addOutcomeLocked(now, failed)
	if !failed {
		b.consecutiveFailures = 0
		return
	}

	b.consecutiveFailures++
	b.lastFailure = now

	succ, fail := b.windowTotalsLocked(now)
	total := succ + fail
	ratioTripped := total >= b.cfg.MinRequests && float64(fail)/float64(total) >= b.cfg.Threshold
	if b.consecutiveFailures >= b.cfg.ConsecutiveLimit || ratioTripped {
		b.trips = 1
		b.nextRetryAt = now.Add(b.jitteredCooldownLocked())
		b.setStateLocked(StateOpen)
	}
}

func (b *Breaker) setStateLocked(s int) {
	b.state = s
	b.stateAtom.Store(int32(s)) //nolint:gosec // state values are 0, 1, 2
}

func (b *Breaker) clearBucketsLocked() {
	for i := range b.buckets {
		b.buckets[i] = bucket{}
	}
}

func (b *Breaker) epoch(now time.Time) int64 {
	return now.UnixNano() / b.cfg.BucketDuration.Nanoseconds()
}

func (b *Breaker) addOutcomeLocked(now time.Time, failed bool) {
	ep := b.epoch(now)
	idx := int(ep % int64(len(b.buckets)))
	if idx < 0 {
		idx += len(b.buckets)
	}
	bk := &b.buckets[idx]
	if bk.epoch != ep {
		bk.epoch = ep
		bk.successes = 0
		bk.failures = 0
	}
	if failed {
		bk.failures++
	} else {
		bk.successes++
	}
}

func (b *Breaker) windowTotalsLocked(now time.Time) (successes, failures int) {
	ep := b.epoch(now)
	n := int64(len(b.buckets))
	for i := range b.buckets {
		bk := &b.buckets[i]
		if bk.epoch > 0 && ep-bk.epoch < n && bk.epoch <= ep {
			successes += bk.successes
			failures += bk.failures
		}
	}
	return successes, failures
}

func (b *Breaker) jitteredCooldownLocked() time.Duration {
	cd := b.cfg.BaseCooldown
	for i := 1; i < b.trips; i++ {
		if cd >= b.cfg.MaxCooldown {
			cd = b.cfg.MaxCooldown
			break
		}
		cd *= 2
	}
	if cd > b.cfg.MaxCooldown {
		cd = b.cfg.MaxCooldown
	}
	if cd <= 0 {
		return 0
	}
	return time.Duration(b.cfg.Rand.Float64() * float64(cd))
}

func (b *Breaker) openUntil(now time.Time) (isOpen bool, retryAt time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == StateOpen && now.Before(b.nextRetryAt) {
		return true, b.nextRetryAt
	}
	return false, time.Time{}
}

// Snapshot returns a point-in-time snapshot of the breaker's state and counts.
func (b *Breaker) Snapshot() BreakerSnapshot {
	now := b.cfg.Clock()
	b.mu.Lock()
	defer b.mu.Unlock()

	succ, fail := b.windowTotalsLocked(now)
	return BreakerSnapshot{
		Name:                b.name,
		State:               b.state,
		Successes:           succ,
		Failures:            fail,
		ConsecutiveFailures: b.consecutiveFailures,
		Trips:               b.trips,
		LastFailure:         b.lastFailure,
		NextRetryAt:         b.nextRetryAt,
	}
}
