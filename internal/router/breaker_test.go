package router

import (
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/provider"
)

type fixedRand float64

func (f fixedRand) Float64() float64 { return float64(f) }

func retryableErr() error {
	return &provider.ProviderError{Provider: "p", Status: 503, Retryable: true, Err: errors.New("unavailable")}
}

func client4xxErr() error {
	return &provider.ProviderError{Provider: "p", Status: 400, Retryable: false, Err: errors.New("bad request")}
}

func TestBreakerStateMachineAnd4xx(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time { return now }

	b := NewBreaker("openai", BreakerConfig{
		ConsecutiveLimit: 3,
		MinRequests:      10,
		Threshold:        0.5,
		BaseCooldown:     10 * time.Second,
		MaxCooldown:      40 * time.Second,
		HalfOpenProbes:   1,
		ProbesToClose:    2,
		Clock:            clock,
		Rand:             fixedRand(0.5), // 50% of cooldown -> 5s on trip 1, 10s on trip 2
	})

	// 4xx errors must NOT trip the breaker.
	for range 10 {
		p, ok := b.Allow()
		if !ok {
			t.Fatal("expected Allow=true")
		}
		p.Done(client4xxErr())
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %d, want Closed after 4xx errors", b.State())
	}

	// 3 consecutive retryable failures trip Closed -> Open.
	for range 3 {
		p, ok := b.Allow()
		if !ok {
			t.Fatal("expected Allow=true")
		}
		p.Done(retryableErr())
	}
	if b.State() != StateOpen {
		t.Fatalf("state = %d, want Open", b.State())
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("expected Allow=false while Open before cooldown")
	}

	// Advance past 5s jittered cooldown -> Open -> HalfOpen on Allow.
	now = now.Add(5 * time.Second)
	p, ok := b.Allow()
	if !ok || b.State() != StateHalfOpen {
		t.Fatalf("expected HalfOpen probe allowed, state=%d ok=%v", b.State(), ok)
	}
	// Second concurrent probe rejected when HalfOpenProbes=1.
	if _, ok2 := b.Allow(); ok2 {
		t.Fatal("expected second concurrent probe rejected")
	}
	// Failure in HalfOpen -> Open with trips=2 (cooldown = 20s * 0.5 = 10s).
	p.Done(retryableErr())
	if b.State() != StateOpen {
		t.Fatalf("state = %d, want Open after failed probe", b.State())
	}
	if snap := b.Snapshot(); snap.Trips != 2 {
		t.Fatalf("Trips = %d, want 2", snap.Trips)
	}

	// Advance 9s -> still Open; advance +1s (10s total) -> HalfOpen.
	now = now.Add(9 * time.Second)
	if _, ok := b.Allow(); ok {
		t.Fatal("expected Open at 9s")
	}
	now = now.Add(1 * time.Second)

	// 2 consecutive probe successes -> Closed (trips reset to 0).
	for i := range 2 {
		probe, ok := b.Allow()
		if !ok {
			t.Fatalf("probe %d not allowed", i)
		}
		probe.Done(nil)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %d, want Closed after ProbesToClose successes", b.State())
	}
	if snap := b.Snapshot(); snap.Trips != 0 {
		t.Fatalf("Trips = %d, want 0 after recovery", snap.Trips)
	}
}

func TestBreakerWindowRolloverAndRatioTrip(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time { return now }

	b := NewBreaker("ant", BreakerConfig{
		Buckets:          5,
		BucketDuration:   2 * time.Second, // 10s window
		MinRequests:      4,
		Threshold:        0.5,
		ConsecutiveLimit: 100, // disable consecutive trip for this test
		Clock:            clock,
	})

	// 1 failure in bucket 0, then advance past entire 10s window.
	p, _ := b.Allow()
	p.Done(retryableErr())
	now = now.Add(12 * time.Second)

	snap := b.Snapshot()
	if snap.Failures != 0 || snap.Successes != 0 {
		t.Fatalf("expected rolled-over window to be empty, got %+v", snap)
	}

	// 2 successes + 2 failures = 4 >= MinRequests, ratio 0.5 >= Threshold -> Open.
	for _, err := range []error{nil, nil, retryableErr(), retryableErr()} {
		pm, ok := b.Allow()
		if !ok {
			t.Fatal("expected Allow=true")
		}
		pm.Done(err)
	}
	if b.State() != StateOpen {
		t.Fatalf("state = %d, want Open from ratio trip", b.State())
	}
}

func TestBreakerHalfOpenConcurrentProbes(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	b := NewBreaker("gem", BreakerConfig{
		ConsecutiveLimit: 1,
		BaseCooldown:     1 * time.Second,
		HalfOpenProbes:   3,
		ProbesToClose:    3,
		Clock:            func() time.Time { return now },
		Rand:             fixedRand(0.5),
	})

	p, _ := b.Allow()
	p.Done(retryableErr())
	now = now.Add(1 * time.Second)

	var allowed atomic.Int32
	var wg sync.WaitGroup
	permits := make(chan *Permit, 100)
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if pm, ok := b.Allow(); ok {
				allowed.Add(1)
				permits <- pm
			}
		}()
	}
	wg.Wait()
	close(permits)

	if got := allowed.Load(); got != 3 {
		t.Fatalf("allowed half-open probes = %d, want 3", got)
	}
	for pm := range permits {
		pm.Done(nil)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %d, want Closed", b.State())
	}
}

func TestBreakerSetAllOpenFallbackAndReload(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	bs := NewBreakerSet(BreakerConfig{
		ConsecutiveLimit: 1,
		BaseCooldown:     10 * time.Second,
		Clock:            func() time.Time { return now },
		Rand:             fixedRand(1.0), // full 10s cooldown
	}, []string{"p1", "p2"})

	// Trip p1 at t=0 (nextRetry = t+10s).
	pm1, _ := bs.Get("p1").Allow()
	pm1.Done(retryableErr())

	// Advance 4s, trip p2 at t=4s (nextRetry = t+14s).
	now = now.Add(4 * time.Second)
	pm2, _ := bs.Get("p2").Allow()
	pm2.Done(retryableErr())

	cands := []Candidate{{Name: "p1"}, {Name: "p2"}}
	filtered := bs.Filter(cands)
	if len(filtered) != 1 || filtered[0].Name != "p1" {
		t.Fatalf("all-open fallback = %+v, want [p1] (soonest cooldown)", filtered)
	}

	// Reload keeps p1 (Open) and adds p3 (Closed), drops p2.
	bs.Reload([]string{"p1", "p3"})
	if bs.Get("p1").State() != StateOpen {
		t.Fatalf("p1 state not preserved across Reload")
	}
	if bs.Get("p2") != nil {
		t.Fatalf("p2 should have been removed by Reload")
	}
	if bs.Get("p3") == nil || bs.Get("p3").State() != StateClosed {
		t.Fatalf("p3 should be Closed after Reload")
	}

	// Filter now returns only healthy p3.
	filtered = bs.Filter([]Candidate{{Name: "p1"}, {Name: "p3"}})
	if len(filtered) != 1 || filtered[0].Name != "p3" {
		t.Fatalf("Filter = %+v, want [p3]", filtered)
	}
}

func BenchmarkAllowParallel(b *testing.B) {
	br := NewBreaker("bench", BreakerConfig{})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p, ok := br.Allow()
			if ok {
				p.Done(nil)
			}
		}
	})
}

func FuzzBreakerEvents(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 0, 1, 2})
	f.Fuzz(func(t *testing.T, ops []byte) {
		now := time.Unix(1_700_000_000, 0)
		b := NewBreaker("fuzz", BreakerConfig{
			ConsecutiveLimit: 2,
			MinRequests:      3,
			BaseCooldown:     time.Second,
			MaxCooldown:      8 * time.Second,
			Clock:            func() time.Time { return now },
		})
		for _, op := range ops {
			switch op % 4 {
			case 0:
				if p, ok := b.Allow(); ok {
					p.Done(nil)
				}
			case 1:
				if p, ok := b.Allow(); ok {
					p.Done(&provider.ProviderError{Status: http.StatusServiceUnavailable, Retryable: true})
				}
			case 2:
				if p, ok := b.Allow(); ok {
					p.Done(&provider.ProviderError{Status: http.StatusBadRequest, Retryable: false})
				}
			case 3:
				now = now.Add(500 * time.Millisecond)
			}
			st := b.State()
			if st != StateClosed && st != StateOpen && st != StateHalfOpen {
				t.Fatalf("invalid state: %d", st)
			}
		}
	})
}
