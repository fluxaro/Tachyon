package admin

import (
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Chaos mode constants.
const (
	ChaosModeError429 = "error_429"
	ChaosModeError500 = "error_500"
	ChaosModeLatency  = "latency"
	ChaosModeHang     = "hang"
	ChaosModeDrop     = "drop"
)

// ErrChaosInjected is the underlying sentinel error for chaos-injected faults.
var ErrChaosInjected = errors.New("chaos fault injected")

// ChaosRule describes an active fault-injection rule for a target provider.
type ChaosRule struct {
	ID        string    `json:"id"`
	Provider  string    `json:"provider"`
	Mode      string    `json:"mode"`
	Percent   int       `json:"percent"`
	LatencyMs int       `json:"latency_ms,omitempty"`
	ExpiresAt time.Time `json:"expires_at"`
}

// ChaosRegistry stores active chaos rules with automatic expiration.
type ChaosRegistry struct {
	mu    sync.RWMutex
	clock func() time.Time
	rng   func() float64
	rules []ChaosRule
}

// NewChaosRegistry creates a ChaosRegistry with optional clock and rand overrides.
func NewChaosRegistry(clock func() time.Time, rng func() float64) *ChaosRegistry {
	if clock == nil {
		clock = time.Now
	}
	if rng == nil {
		rng = rand.Float64 //nolint:gosec // non-crypto PRNG for chaos percentage sampling
	}
	return &ChaosRegistry{
		clock: clock,
		rng:   rng,
	}
}

func validChaosMode(mode string) bool {
	switch mode {
	case ChaosModeError429, ChaosModeError500, ChaosModeLatency, ChaosModeHang, ChaosModeDrop:
		return true
	default:
		return false
	}
}

// Add validates and registers a new chaos rule expiring after duration.
func (r *ChaosRegistry) Add(prov, mode string, percent, latencyMs int, duration time.Duration) (ChaosRule, error) {
	prov = strings.TrimSpace(prov)
	if prov == "" {
		return ChaosRule{}, errors.New("provider is required")
	}
	if !validChaosMode(mode) {
		return ChaosRule{}, fmt.Errorf("invalid chaos mode %q", mode)
	}
	if percent < 1 || percent > 100 {
		return ChaosRule{}, errors.New("percent must be between 1 and 100")
	}
	if duration <= 0 || duration > 24*time.Hour {
		return ChaosRule{}, errors.New("duration must be between 1ms and 24h")
	}
	if mode == ChaosModeLatency && latencyMs <= 0 {
		latencyMs = 500
	}

	var idBytes [8]byte
	if _, err := cryptorand.Read(idBytes[:]); err != nil {
		return ChaosRule{}, err
	}

	rule := ChaosRule{
		ID:        "ch_" + hex.EncodeToString(idBytes[:]),
		Provider:  prov,
		Mode:      mode,
		Percent:   percent,
		LatencyMs: latencyMs,
		ExpiresAt: r.clock().UTC().Add(duration),
	}

	r.mu.Lock()
	r.pruneExpiredLocked()
	r.rules = append(r.rules, rule)
	r.mu.Unlock()
	return rule, nil
}

// Delete removes a chaos rule by ID, returning true if it existed.
func (r *ChaosRegistry) Delete(id string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, rule := range r.rules {
		if rule.ID == id {
			r.rules = append(r.rules[:i], r.rules[i+1:]...)
			return true
		}
	}
	return false
}

// ActiveRules returns all unexpired chaos rules.
func (r *ChaosRegistry) ActiveRules() []ChaosRule {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.pruneExpiredLocked()
	out := make([]ChaosRule, len(r.rules))
	copy(out, r.rules)
	r.mu.Unlock()
	return out
}

// Match evaluates active rules for providerName and returns the first matching
// rule whose percentage roll succeeds.
func (r *ChaosRegistry) Match(providerName string) (ChaosRule, bool) {
	if r == nil {
		return ChaosRule{}, false
	}
	now := r.clock().UTC()
	r.mu.RLock()
	for _, rule := range r.rules {
		if !now.Before(rule.ExpiresAt) {
			continue
		}
		if rule.Provider != providerName {
			continue
		}
		if r.rng()*100.0 < float64(rule.Percent) {
			r.mu.RUnlock()
			return rule, true
		}
	}
	r.mu.RUnlock()
	return ChaosRule{}, false
}

func (r *ChaosRegistry) pruneExpiredLocked() {
	now := r.clock().UTC()
	n := 0
	for _, rule := range r.rules {
		if now.Before(rule.ExpiresAt) {
			r.rules[n] = rule
			n++
		}
	}
	r.rules = r.rules[:n]
}

type createChaosRequest struct {
	Provider  string `json:"provider"`
	Mode      string `json:"mode"`
	Percent   int    `json:"percent"`
	LatencyMs int    `json:"latency_ms,omitempty"`
	Duration  string `json:"duration"`
}

func (h *Handler) handleCreateChaos(w http.ResponseWriter, r *http.Request) {
	if !h.deps.ChaosEnabled || h.deps.Chaos == nil {
		writeError(w, http.StatusNotFound, "invalid_request_error", "chaos_disabled", "chaos simulator is disabled")
		return
	}

	var req createChaosRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}

	dur, err := time.ParseDuration(req.Duration)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_duration", "duration must be a valid Go duration string")
		return
	}

	rule, err := h.deps.Chaos.Add(req.Provider, req.Mode, req.Percent, req.LatencyMs, dur)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_chaos_rule", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, rule)
}

func (h *Handler) handleDeleteChaos(w http.ResponseWriter, r *http.Request) {
	if !h.deps.ChaosEnabled || h.deps.Chaos == nil {
		writeError(w, http.StatusNotFound, "invalid_request_error", "chaos_disabled", "chaos simulator is disabled")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_id", "chaos rule id is required")
		return
	}
	if !h.deps.Chaos.Delete(id) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "not_found", "chaos rule not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "id": id})
}
