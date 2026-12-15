// Package router resolves public model aliases to ordered upstream target plans.
package router

import (
	"errors"
	"math/rand/v2"
	"sync/atomic"
)

var (
	// ErrUnknownModel is returned when a requested model alias is not configured.
	ErrUnknownModel = errors.New("router: unknown model")
	// ErrNoHealthyTarget is returned when all targets are filtered out.
	ErrNoHealthyTarget = errors.New("router: no healthy target available")
)

// Rand provides uniform float64 values in [0.0, 1.0) for deterministic testing.
type Rand interface {
	Float64() float64
}

type defaultRand struct{}

func (defaultRand) Float64() float64 {
	return rand.Float64() //nolint:gosec // non-crypto PRNG for weighted load balancing
}

// Router plans ordered upstream attempts for public model aliases using an
// atomically swappable Table.
type Router struct {
	table atomic.Pointer[Table]

	// Filter is an optional hook (nil-safe) applied before ordering candidates,
	// used by circuit breakers in P13/P14.
	Filter func([]Candidate) []Candidate
}

// New creates a Router initialized with table.
func New(table *Table) *Router {
	r := &Router{}
	r.table.Store(table)
	return r
}

// Swap atomically replaces the active routing Table.
func (r *Router) Swap(table *Table) {
	r.table.Store(table)
}

// Models returns the sorted list of public model aliases in the active Table.
func (r *Router) Models() []string {
	return r.table.Load().Models()
}

// Plan returns an ordered list of Candidates to attempt for model.
// If rng is nil, a goroutine-safe math/rand/v2 source is used.
func (r *Router) Plan(model string, rng Rand) ([]Candidate, error) {
	tbl := r.table.Load()
	if tbl == nil {
		return nil, ErrUnknownModel
	}
	entry, ok := tbl.entries[model]
	if !ok {
		return nil, ErrUnknownModel
	}

	cands := make([]Candidate, len(entry.candidates))
	copy(cands, entry.candidates)

	if r.Filter != nil {
		cands = r.Filter(cands)
		if len(cands) == 0 {
			return nil, ErrNoHealthyTarget
		}
	}

	if len(cands) <= 1 {
		return cands, nil
	}

	if rng == nil {
		rng = defaultRand{}
	}

	switch entry.strategy {
	case "priority":
		orderPriority(cands, rng)
	default:
		orderWeighted(cands, rng)
	}
	return cands, nil
}

// orderWeighted orders positive-weight candidates by weighted random sampling
// without replacement, leaving zero-weight candidates at the end as fallbacks.
func orderWeighted(cands []Candidate, rng Rand) {
	posEnd := 0
	for i := range cands {
		if cands[i].Weight > 0 {
			cands[posEnd], cands[i] = cands[i], cands[posEnd]
			posEnd++
		}
	}
	if posEnd <= 1 {
		return
	}

	totalWeight := 0
	for i := 0; i < posEnd; i++ {
		totalWeight += cands[i].Weight
	}

	for i := 0; i < posEnd-1; i++ {
		target := rng.Float64() * float64(totalWeight)
		cum := 0
		picked := posEnd - 1
		for j := i; j < posEnd; j++ {
			cum += cands[j].Weight
			if float64(cum) > target {
				picked = j
				break
			}
		}
		cands[i], cands[picked] = cands[picked], cands[i]
		totalWeight -= cands[i].Weight
	}
}

// orderPriority assumes cands is pre-sorted by Priority ascending and breaks
// ties within each equal-priority group using weighted random ordering.
func orderPriority(cands []Candidate, rng Rand) {
	start := 0
	for start < len(cands) {
		end := start + 1
		for end < len(cands) && cands[end].Priority == cands[start].Priority {
			end++
		}
		if end-start > 1 {
			orderWeighted(cands[start:end], rng)
		}
		start = end
	}
}
