package router

import (
	"sort"
	"sync"
)

// BreakerSet manages per-provider circuit breakers concurrently.
type BreakerSet struct {
	mu       sync.RWMutex
	cfg      BreakerConfig
	breakers map[string]*Breaker
}

// NewBreakerSet creates a BreakerSet initialized for the given provider names.
func NewBreakerSet(cfg BreakerConfig, providers []string) *BreakerSet {
	cfg = cfg.withDefaults()
	m := make(map[string]*Breaker, len(providers))
	for _, name := range providers {
		m[name] = NewBreaker(name, cfg)
	}
	return &BreakerSet{
		cfg:      cfg,
		breakers: m,
	}
}

// Get returns the Breaker for provider name, or nil if not registered.
func (s *BreakerSet) Get(name string) *Breaker {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.breakers[name]
}

// Reload updates the set to match providers, preserving existing Breaker
// state for unchanged provider names.
func (s *BreakerSet) Reload(providers []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := make(map[string]*Breaker, len(providers))
	for _, name := range providers {
		if existing, ok := s.breakers[name]; ok {
			next[name] = existing
		} else {
			next[name] = NewBreaker(name, s.cfg)
		}
	}
	s.breakers = next
}

// Snapshots returns sorted point-in-time snapshots of all breakers in the set.
func (s *BreakerSet) Snapshots() []BreakerSnapshot {
	s.mu.RLock()
	list := make([]*Breaker, 0, len(s.breakers))
	for _, b := range s.breakers {
		list = append(list, b)
	}
	s.mu.RUnlock()

	out := make([]BreakerSnapshot, len(list))
	for i, b := range list {
		out[i] = b.Snapshot()
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// Filter implements Router.Filter: it removes candidates whose breaker is
// currently Open (with unexpired cooldown). If all candidates are Open, it keeps
// the single candidate whose cooldown expires soonest.
func (s *BreakerSet) Filter(cands []Candidate) []Candidate {
	if s == nil || len(cands) == 0 {
		return cands
	}
	now := s.cfg.Clock()

	healthy := make([]Candidate, 0, len(cands))
	bestIdx := 0
	var soonestRetry = now.Add(24 * 365 * 100 * 1000) // sentinel far future
	hasSoonest := false

	for i, c := range cands {
		b := s.Get(c.Name)
		if b == nil {
			healthy = append(healthy, c)
			continue
		}
		isOpen, retryAt := b.openUntil(now)
		if !isOpen {
			healthy = append(healthy, c)
			continue
		}
		if !hasSoonest || retryAt.Before(soonestRetry) {
			soonestRetry = retryAt
			bestIdx = i
			hasSoonest = true
		}
	}

	if len(healthy) > 0 {
		return healthy
	}
	if bestIdx < 0 || bestIdx >= len(cands) {
		bestIdx = 0
	}
	return []Candidate{cands[bestIdx]}
}
