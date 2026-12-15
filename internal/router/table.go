package router

import (
	"fmt"
	"sort"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
)

// Prices holds per-million-token pricing in integer micro-USD.
type Prices struct {
	InputMicroUSD  int64
	OutputMicroUSD int64
}

// Candidate represents a single upstream target in a routing plan.
type Candidate struct {
	Name          string
	Provider      provider.Provider
	UpstreamModel string
	Weight        int
	Priority      int
	Prices        Prices
}

type modelEntry struct {
	strategy   string
	candidates []Candidate
}

// Table is an immutable routing snapshot built from configuration.
type Table struct {
	entries map[string]modelEntry
	models  []string
}

// BuildTable constructs an immutable routing Table from cfg and initialized
// provider adapters.
func BuildTable(cfg *config.Config, providers map[string]provider.Provider) (*Table, error) {
	entries := make(map[string]modelEntry, len(cfg.Models))
	names := make([]string, 0, len(cfg.Models))

	for _, m := range cfg.Models {
		if len(m.Targets) == 0 {
			return nil, fmt.Errorf("router: model %q has no targets", m.Name)
		}
		cands := make([]Candidate, len(m.Targets))
		for i, t := range m.Targets {
			p, ok := providers[t.Provider]
			if !ok {
				return nil, fmt.Errorf("router: model %q references unknown provider %q", m.Name, t.Provider)
			}
			cands[i] = Candidate{
				Name:          t.Provider,
				Provider:      p,
				UpstreamModel: t.UpstreamModel,
				Weight:        t.Weight,
				Priority:      t.Priority,
				Prices: Prices{
					InputMicroUSD:  t.InputPriceMicroUSD,
					OutputMicroUSD: t.OutputPriceMicroUSD,
				},
			}
		}

		strategy := m.Strategy
		if strategy == "" {
			strategy = "weighted"
		}
		if strategy == "priority" {
			sort.SliceStable(cands, func(i, j int) bool {
				return cands[i].Priority < cands[j].Priority
			})
		}

		entries[m.Name] = modelEntry{
			strategy:   strategy,
			candidates: cands,
		}
		names = append(names, m.Name)
	}
	sort.Strings(names)

	return &Table{
		entries: entries,
		models:  names,
	}, nil
}

// Models returns the sorted list of public model aliases in the table.
func (t *Table) Models() []string {
	if t == nil {
		return nil
	}
	cp := make([]string, len(t.models))
	copy(cp, t.models)
	return cp
}
