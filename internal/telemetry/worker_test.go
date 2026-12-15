package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

type fakeWriter struct {
	mu      sync.Mutex
	batches [][]Event
	written atomic.Int64
	err     error
	blockCh chan struct{}
}

func (f *fakeWriter) WriteBatch(ctx context.Context, events []Event) error {
	if f.blockCh != nil {
		select {
		case <-f.blockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	cp := make([]Event, len(events))
	copy(cp, events)
	f.batches = append(f.batches, cp)
	f.written.Add(int64(len(events)))
	return nil
}

type fakeTicker struct {
	ch chan time.Time
}

func (t *fakeTicker) C() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop()               {}

func TestEmitNonBlocking1MWithStalledWriter(t *testing.T) {
	t.Parallel()

	block := make(chan struct{})
	fw := &fakeWriter{blockCh: block}
	p := NewPipeline(fw, Options{
		QueueSize:     64,
		Workers:       1,
		BatchSize:     32,
		FlushInterval: time.Hour,
		SpillPath:     filepath.Join(t.TempDir(), "spill.jsonl"),
		Logger:        discardLogger(),
	})

	start := time.Now()
	for range 1_000_000 {
		p.Emit(Event{RequestID: "req_1", Model: "gpt-4o"})
	}
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("1M Emits took too long (%v), expected non-blocking", elapsed)
	}

	st := p.Stats()
	if st.Dropped == 0 {
		t.Fatalf("expected dropped > 0 with stalled writer and queue 64")
	}

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p.Close(ctx)
}

func TestBatchingBySizeAndFakeTicker(t *testing.T) {
	t.Parallel()

	tk := &fakeTicker{ch: make(chan time.Time, 4)}
	fw := &fakeWriter{}
	p := NewPipeline(fw, Options{
		QueueSize:     100,
		Workers:       1,
		BatchSize:     3,
		FlushInterval: time.Second,
		SpillPath:     filepath.Join(t.TempDir(), "spill.jsonl"),
		Logger:        discardLogger(),
		NewTicker:     func(time.Duration) Ticker { return tk },
	})

	// 3 events trigger immediate size flush.
	for range 3 {
		p.Emit(Event{RequestID: "r"})
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && fw.written.Load() < 3 {
		time.Sleep(5 * time.Millisecond)
	}
	if fw.written.Load() != 3 {
		t.Fatalf("written = %d, want 3 from size batch", fw.written.Load())
	}

	// 1 event flushed via fake ticker.
	p.Emit(Event{RequestID: "r4"})
	tk.ch <- time.Now()
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && fw.written.Load() < 4 {
		time.Sleep(5 * time.Millisecond)
	}
	if fw.written.Load() != 4 {
		t.Fatalf("written = %d, want 4 after ticker", fw.written.Load())
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	p.Close(ctx)
}

func TestRetrySpillAndStartupReplay(t *testing.T) {
	t.Parallel()

	spillPath := filepath.Join(t.TempDir(), "spill.jsonl")
	failing := &fakeWriter{err: errors.New("db down")}
	p1 := NewPipeline(failing, Options{
		QueueSize:     100,
		Workers:       1,
		BatchSize:     5,
		FlushInterval: 10 * time.Millisecond,
		MaxRetries:    2,
		RetryBase:     2 * time.Millisecond,
		SpillPath:     spillPath,
		Logger:        discardLogger(),
	})

	for range 5 {
		p1.Emit(Event{RequestID: "spilled-1", Model: "gpt-4o"})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	st1 := p1.Close(ctx)
	if st1.Spilled != 5 {
		t.Fatalf("Spilled = %d, want 5", st1.Spilled)
	}

	// Startup replay on p2 with working writer.
	okWriter := &fakeWriter{}
	p2 := NewPipeline(okWriter, Options{
		QueueSize: 100,
		Workers:   1,
		BatchSize: 2,
		SpillPath: spillPath,
		Logger:    discardLogger(),
	})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && okWriter.written.Load() < 5 {
		time.Sleep(5 * time.Millisecond)
	}
	p2.Close(ctx)

	if okWriter.written.Load() != 5 {
		t.Fatalf("replayed = %d, want 5", okWriter.written.Load())
	}
	if _, err := os.Stat(spillPath); !os.IsNotExist(err) {
		t.Fatalf("expected spill file to be removed after replay, err=%v", err)
	}
}

func TestGracefulDrain10000AndConcurrentCloseRace(t *testing.T) {
	t.Parallel()

	// 1. Emit 10,000 and Close -> zero events lost.
	fw := &fakeWriter{}
	p := NewPipeline(fw, Options{
		QueueSize:     10000,
		Workers:       2,
		BatchSize:     500,
		FlushInterval: 50 * time.Millisecond,
		SpillPath:     filepath.Join(t.TempDir(), "spill.jsonl"),
		Logger:        discardLogger(),
	})
	for range 10000 {
		if !p.Emit(Event{RequestID: "req"}) {
			t.Fatal("unexpected drop in 10000 buffer")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st := p.Close(ctx)
	if st.Written != 10000 || st.Dropped != 0 {
		t.Fatalf("drain mismatch: written=%d dropped=%d", st.Written, st.Dropped)
	}

	// Emit after Close is safe and counts as dropped.
	if p.Emit(Event{RequestID: "after"}) {
		t.Fatal("expected Emit after Close to return false")
	}
	if p.Stats().Dropped != 1 {
		t.Fatalf("expected Dropped=1 after post-close Emit, got %d", p.Stats().Dropped)
	}

	// 2. 64 concurrent producers racing with Close.
	pRace := NewPipeline(&fakeWriter{}, Options{
		QueueSize: 1000,
		Workers:   2,
		SpillPath: filepath.Join(t.TempDir(), "spill2.jsonl"),
		Logger:    discardLogger(),
	})
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				pRace.Emit(Event{RequestID: "race"})
			}
		}()
	}
	time.Sleep(2 * time.Millisecond)
	pRace.Close(ctx)
	wg.Wait()
}

func BenchmarkEmit(b *testing.B) {
	p := NewPipeline(&fakeWriter{}, Options{
		QueueSize: 10000,
		Workers:   2,
		BatchSize: 500,
		SpillPath: filepath.Join(b.TempDir(), "spill.jsonl"),
		Logger:    discardLogger(),
	})
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		p.Close(ctx)
	}()

	ev := Event{RequestID: "bench", Model: "gpt-4o", Status: 200}
	b.ReportAllocs()
	for b.Loop() {
		p.Emit(ev)
	}
}
