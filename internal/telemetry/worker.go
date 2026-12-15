package telemetry

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultQueueSize     = 10000
	defaultWorkers       = 2
	defaultBatchSize     = 500
	defaultFlushInterval = 2 * time.Second
	defaultMaxRetries    = 3
	defaultRetryBase     = 50 * time.Millisecond
	defaultSpillPath     = "./tachyon-spill.jsonl"
)

// Ticker abstracts time.Ticker for deterministic unit tests.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

type stdTicker struct {
	t *time.Ticker
}

func (s *stdTicker) C() <-chan time.Time { return s.t.C }
func (s *stdTicker) Stop()               { s.t.Stop() }

// Options configures the telemetry Pipeline.
type Options struct {
	QueueSize     int
	Workers       int
	BatchSize     int
	FlushInterval time.Duration
	MaxRetries    int
	RetryBase     time.Duration
	SpillPath     string
	Logger        *slog.Logger
	NewTicker     func(time.Duration) Ticker
}

// Pipeline buffers telemetry Events in a bounded channel and flushes them
// asynchronously via a worker pool.
//
// Semantics: at-least-once delivery. request_id uniqueness is not enforced in
// request_logs, so spill replay after a partial failure may duplicate rows.
type Pipeline struct {
	writer BatchWriter
	opts   Options
	logger *slog.Logger

	ch     chan Event
	emitMu sync.RWMutex
	closed atomic.Bool

	counters pipelineCounters
	spillMu  sync.Mutex

	replayCtx    context.Context
	replayCancel context.CancelFunc
	workerWG     sync.WaitGroup
	replayWG     sync.WaitGroup
}

// NewPipeline creates and starts a telemetry Pipeline and any background spill
// replay goroutine. Call Close(ctx) during shutdown.
func NewPipeline(writer BatchWriter, opts Options) *Pipeline {
	if opts.QueueSize <= 0 {
		opts.QueueSize = defaultQueueSize
	}
	if opts.Workers <= 0 {
		opts.Workers = defaultWorkers
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = defaultFlushInterval
	}
	if opts.MaxRetries <= 0 {
		opts.MaxRetries = defaultMaxRetries
	}
	if opts.RetryBase <= 0 {
		opts.RetryBase = defaultRetryBase
	}
	if opts.SpillPath == "" {
		opts.SpillPath = defaultSpillPath
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if opts.NewTicker == nil {
		opts.NewTicker = func(d time.Duration) Ticker {
			return &stdTicker{t: time.NewTicker(d)}
		}
	}
	if writer == nil {
		writer = &NoopWriter{Logger: logger}
	}

	replayCtx, replayCancel := context.WithCancel(context.Background())
	p := &Pipeline{
		writer:       writer,
		opts:         opts,
		logger:       logger,
		ch:           make(chan Event, opts.QueueSize),
		replayCtx:    replayCtx,
		replayCancel: replayCancel,
	}

	for range opts.Workers {
		p.workerWG.Add(1)
		go p.runWorker()
	}

	p.replayWG.Add(1)
	go p.replaySpillOnStartup()

	return p
}

// Emit enqueues ev without blocking. If the queue is full or the pipeline is
// closed, the event is dropped and the dropped counter is incremented.
func (p *Pipeline) Emit(ev Event) bool {
	if p == nil || p.closed.Load() {
		if p != nil {
			p.counters.dropped.Add(1)
		}
		return false
	}

	p.emitMu.RLock()
	defer p.emitMu.RUnlock()
	if p.closed.Load() {
		p.counters.dropped.Add(1)
		return false
	}

	select {
	case p.ch <- ev:
		p.counters.emitted.Add(1)
		return true
	default:
		p.counters.dropped.Add(1)
		return false
	}
}

// Stats returns current pipeline counters.
func (p *Pipeline) Stats() Stats {
	return Stats{
		Emitted:  p.counters.emitted.Load(),
		Written:  p.counters.written.Load(),
		Dropped:  p.counters.dropped.Load(),
		Spilled:  p.counters.spilled.Load(),
		QueueLen: int64(len(p.ch)),
	}
}

// Close stops accepting new events, drains the buffered channel, flushes all
// workers, and waits up to ctx.Done() for completion.
func (p *Pipeline) Close(ctx context.Context) Stats {
	if p == nil {
		return Stats{}
	}
	if !p.closed.Swap(true) {
		p.replayCancel()
		p.emitMu.Lock()
		close(p.ch)
		p.emitMu.Unlock()
	}

	done := make(chan struct{})
	go func() {
		p.workerWG.Wait()
		p.replayWG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}
	return p.Stats()
}

func (p *Pipeline) runWorker() {
	defer p.workerWG.Done()

	tk := p.opts.NewTicker(p.opts.FlushInterval)
	defer tk.Stop()

	batch := make([]Event, 0, p.opts.BatchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		p.writeWithRetryOrSpill(batch)
		batch = batch[:0]
	}

	for {
		select {
		case ev, ok := <-p.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, ev)
			if len(batch) >= p.opts.BatchSize {
				flush()
			}
		case <-tk.C():
			flush()
		}
	}
}

func (p *Pipeline) writeWithRetryOrSpill(batch []Event) {
	var err error
	backoff := p.opts.RetryBase
	for attempt := range p.opts.MaxRetries {
		if attempt > 0 {
			time.Sleep(backoff)
			backoff *= 2
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = p.writer.WriteBatch(ctx, batch)
		cancel()
		if err == nil {
			p.counters.written.Add(int64(len(batch)))
			return
		}
	}

	p.logger.Error("telemetry batch write failed, spilling to disk", "count", len(batch), "error", err.Error())
	if spillErr := p.spillBatch(batch); spillErr != nil {
		p.logger.Error("telemetry spill write failed", "count", len(batch), "error", spillErr.Error())
		p.counters.dropped.Add(int64(len(batch)))
		return
	}
	p.counters.spilled.Add(int64(len(batch)))
}

func (p *Pipeline) spillBatch(batch []Event) error {
	p.spillMu.Lock()
	defer p.spillMu.Unlock()

	f, err := os.OpenFile(p.opts.SpillPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // configured spill file path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	w := bufio.NewWriter(f)
	for _, ev := range batch {
		line, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := w.Write(line); err != nil {
			return err
		}
		if err := w.WriteByte('\n'); err != nil {
			return err
		}
	}
	return w.Flush()
}

func (p *Pipeline) replaySpillOnStartup() {
	defer p.replayWG.Done()

	p.spillMu.Lock()
	data, err := os.ReadFile(p.opts.SpillPath) //nolint:gosec // configured spill file path
	p.spillMu.Unlock()
	if err != nil || len(data) == 0 {
		return
	}

	var batch []Event
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if p.replayCtx.Err() != nil {
			return
		}
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var ev Event
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		batch = append(batch, ev)
		if len(batch) >= p.opts.BatchSize {
			if err := p.writer.WriteBatch(p.replayCtx, batch); err != nil {
				p.logger.Warn("telemetry spill replay failed", "error", err.Error())
				return
			}
			p.counters.written.Add(int64(len(batch)))
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := p.writer.WriteBatch(p.replayCtx, batch); err != nil {
			p.logger.Warn("telemetry spill replay failed", "error", err.Error())
			return
		}
		p.counters.written.Add(int64(len(batch)))
	}

	p.spillMu.Lock()
	_ = os.Remove(p.opts.SpillPath)
	p.spillMu.Unlock()
}
