package router

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
)

type stubProvider struct {
	name string
}

func (s *stubProvider) Name() string { return s.name }
func (s *stubProvider) Chat(context.Context, *provider.ChatRequest) (*provider.ChatResponse, error) {
	return nil, nil
}
func (s *stubProvider) ChatStream(context.Context, *provider.ChatRequest) (provider.Stream, error) {
	return nil, nil
}
func (s *stubProvider) Embed(context.Context, *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	return nil, nil
}

func TestWeightedDistribution(t *testing.T) {
	t.Parallel()

	provs := map[string]provider.Provider{
		"a": &stubProvider{name: "a"},
		"b": &stubProvider{name: "b"},
		"c": &stubProvider{name: "c"},
	}
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name:     "m1",
			Strategy: "weighted",
			Targets: []config.TargetConfig{
				{Provider: "a", UpstreamModel: "m-a", Weight: 70},
				{Provider: "b", UpstreamModel: "m-b", Weight: 20},
				{Provider: "c", UpstreamModel: "m-c", Weight: 10},
			},
		}},
	}
	tbl, err := BuildTable(cfg, provs)
	if err != nil {
		t.Fatal(err)
	}
	r := New(tbl)

	src := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // deterministic test PRNG
	counts := map[string]int{}
	const draws = 10000
	for range draws {
		plan, err := r.Plan("m1", src)
		if err != nil {
			t.Fatal(err)
		}
		if len(plan) != 3 {
			t.Fatalf("len(plan) = %d, want 3", len(plan))
		}
		counts[plan[0].Name]++
	}

	want := map[string]float64{"a": 0.70, "b": 0.20, "c": 0.10}
	for k, exp := range want {
		got := float64(counts[k]) / float64(draws)
		if math.Abs(got-exp) > 0.03 {
			t.Fatalf("provider %s share = %.4f, want %.2f +/- 0.03", k, got, exp)
		}
	}
}

func TestPriorityOrderingAndZeroWeightFallback(t *testing.T) {
	t.Parallel()

	provs := map[string]provider.Provider{
		"p1": &stubProvider{name: "p1"},
		"p2": &stubProvider{name: "p2"},
		"p3": &stubProvider{name: "p3"},
	}

	t.Run("priority ascending", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{
			Models: []config.ModelConfig{{
				Name:     "m",
				Strategy: "priority",
				Targets: []config.TargetConfig{
					{Provider: "p3", UpstreamModel: "u3", Priority: 3, Weight: 1},
					{Provider: "p1", UpstreamModel: "u1", Priority: 1, Weight: 1},
					{Provider: "p2", UpstreamModel: "u2", Priority: 2, Weight: 1},
				},
			}},
		}
		tbl, err := BuildTable(cfg, provs)
		if err != nil {
			t.Fatal(err)
		}
		r := New(tbl)
		plan, err := r.Plan("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		if plan[0].Name != "p1" || plan[1].Name != "p2" || plan[2].Name != "p3" {
			t.Fatalf("unexpected priority order: %+v", plan)
		}
	})

	t.Run("zero weight last resort", func(t *testing.T) {
		t.Parallel()
		cfg := &config.Config{
			Models: []config.ModelConfig{{
				Name:     "m",
				Strategy: "weighted",
				Targets: []config.TargetConfig{
					{Provider: "p1", UpstreamModel: "u1", Weight: 0},
					{Provider: "p2", UpstreamModel: "u2", Weight: 10},
					{Provider: "p3", UpstreamModel: "u3", Weight: 0},
				},
			}},
		}
		tbl, err := BuildTable(cfg, provs)
		if err != nil {
			t.Fatal(err)
		}
		r := New(tbl)
		plan, err := r.Plan("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		if plan[0].Name != "p2" {
			t.Fatalf("first candidate = %q, want p2 (non-zero weight)", plan[0].Name)
		}
	})

	t.Run("unknown model", func(t *testing.T) {
		t.Parallel()
		tbl, err := BuildTable(&config.Config{}, provs)
		if err != nil {
			t.Fatal(err)
		}
		r := New(tbl)
		_, err = r.Plan("missing", nil)
		if !errors.Is(err, ErrUnknownModel) {
			t.Fatalf("err = %v, want ErrUnknownModel", err)
		}
	})
}

func TestConcurrentPlanWhileSwap(t *testing.T) {
	t.Parallel()

	provs := map[string]provider.Provider{
		"a": &stubProvider{name: "a"},
		"b": &stubProvider{name: "b"},
	}
	t1, _ := BuildTable(&config.Config{
		Models: []config.ModelConfig{{
			Name: "m", Strategy: "weighted",
			Targets: []config.TargetConfig{{Provider: "a", UpstreamModel: "u1", Weight: 1}},
		}},
	}, provs)
	t2, _ := BuildTable(&config.Config{
		Models: []config.ModelConfig{{
			Name: "m", Strategy: "weighted",
			Targets: []config.TargetConfig{{Provider: "b", UpstreamModel: "u2", Weight: 1}},
		}},
	}, provs)

	r := New(t1)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				plan, err := r.Plan("m", nil)
				if err != nil || len(plan) != 1 {
					t.Errorf("Plan failed: plan=%v err=%v", plan, err)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 200 {
			if i%2 == 0 {
				r.Swap(t2)
			} else {
				r.Swap(t1)
			}
		}
	}()
	wg.Wait()
}

// Goal: < 500 ns/op, <= 2 allocs/op.
func BenchmarkPlan(b *testing.B) {
	provs := map[string]provider.Provider{
		"a": &stubProvider{name: "a"},
		"b": &stubProvider{name: "b"},
		"c": &stubProvider{name: "c"},
	}
	tbl, err := BuildTable(&config.Config{
		Models: []config.ModelConfig{{
			Name:     "m",
			Strategy: "weighted",
			Targets: []config.TargetConfig{
				{Provider: "a", UpstreamModel: "u1", Weight: 70},
				{Provider: "b", UpstreamModel: "u2", Weight: 20},
				{Provider: "c", UpstreamModel: "u3", Weight: 10},
			},
		}},
	}, provs)
	if err != nil {
		b.Fatal(err)
	}
	r := New(tbl)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := r.Plan("m", nil); err != nil {
			b.Fatal(err)
		}
	}
}
