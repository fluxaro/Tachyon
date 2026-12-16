package cache

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/fluxaro/tachyon/internal/provider"
)

// ErrMiss is returned by Store.Get when a key is not present in the cache.
var ErrMiss = errors.New("cache: miss")

// Store is the minimal persistence interface required by L1.
type Store interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
}

// RedisStore implements Store backed by a go-redis client.
type RedisStore struct {
	client redis.Cmdable
}

// NewRedisStore creates a RedisStore using the provided go-redis client.
func NewRedisStore(client redis.Cmdable) *RedisStore {
	return &RedisStore{client: client}
}

// Get fetches the raw cached bytes for key, returning ErrMiss when absent.
func (s *RedisStore) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := s.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrMiss
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Set stores value under key with the given TTL.
func (s *RedisStore) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.client.Set(ctx, key, value, ttl).Err()
}

// L1 is an exact-match response cache backed by Store with singleflight
// stampede protection and fail-open error handling.
type L1 struct {
	store Store
	opts  Options
	sf    singleflight.Group
}

// NewL1 creates a new L1 cache over store with the given options.
func NewL1(store Store, opts Options) *L1 {
	return &L1{
		store: store,
		opts:  opts.withDefaults(),
	}
}

// Get looks up key in L1. Any store or decode error is logged and treated as a
// cache miss (fail-open).
func (l *L1) Get(ctx context.Context, key string) (*Entry, bool) {
	if l == nil || l.store == nil {
		return nil, false
	}
	raw, err := l.store.Get(ctx, key)
	if err != nil {
		if !errors.Is(err, ErrMiss) && l.opts.Logger != nil {
			l.opts.Logger.Warn("l1 cache get failed; treating as miss",
				slog.String("cache_key", key),
				slog.String("error", err.Error()),
			)
		}
		return nil, false
	}
	var entry Entry
	if err := json.Unmarshal(raw, &entry); err != nil {
		if l.opts.Logger != nil {
			l.opts.Logger.Warn("l1 cache decode failed; treating as miss",
				slog.String("cache_key", key),
				slog.String("error", err.Error()),
			)
		}
		return nil, false
	}
	if entry.Version != Version {
		return nil, false
	}
	return &entry, true
}

// Set writes entry to L1 if its serialized size does not exceed MaxBodyBytes.
// Any store error is logged and ignored (fail-open).
func (l *L1) Set(ctx context.Context, key string, entry *Entry) {
	if l == nil || l.store == nil || entry == nil {
		return
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		if l.opts.Logger != nil {
			l.opts.Logger.Warn("l1 cache encode failed",
				slog.String("cache_key", key),
				slog.String("error", err.Error()),
			)
		}
		return
	}
	if len(raw) > l.opts.MaxBodyBytes {
		return
	}
	if err := l.store.Set(ctx, key, raw, l.opts.TTL); err != nil && l.opts.Logger != nil {
		l.opts.Logger.Warn("l1 cache set failed",
			slog.String("cache_key", key),
			slog.String("error", err.Error()),
		)
	}
}

// Do checks L1 for key and, on a miss, coalesces concurrent callers via
// singleflight. Followers wait up to SingleflightWait before falling back to
// calling fn directly. The boolean return reports whether the result came from
// L1 or a coalesced singleflight leader (i.e. did not call upstream itself).
func (l *L1) Do(ctx context.Context, key string, fn func(context.Context) (*Entry, error)) (*Entry, bool, error) {
	if entry, ok := l.Get(ctx, key); ok {
		return entry, true, nil
	}

	// Leader uses a context detached from any single follower's cancellation,
	// bounded so it cannot outlive a reasonable request window.
	leaderTimeout := max(l.opts.SingleflightWait*2, 30*time.Second)
	ch := l.sf.DoChan(key, func() (any, error) {
		leaderCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaderTimeout)
		defer cancel()

		entry, err := fn(leaderCtx)
		if err != nil {
			return nil, err
		}
		if entry != nil {
			l.Set(leaderCtx, key, entry)
		}
		return entry, nil
	})

	timer := time.NewTimer(l.opts.SingleflightWait)
	defer timer.Stop()

	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, false, res.Err
		}
		entry, _ := res.Val.(*Entry)
		return entry, res.Shared, nil
	case <-timer.C:
		// Bounded wait exceeded; let this caller go upstream directly.
		entry, err := fn(ctx)
		return entry, false, err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// teeStream wraps a provider.Stream to capture chunks for L1 caching without
// delaying delivery to the caller.
type teeStream struct {
	inner      provider.Stream
	maxBytes   int
	onComplete func(*Entry)

	mu         sync.Mutex
	chunks     []provider.Chunk
	totalBytes int
	sawFinish  bool
	finishRsn  string
	eof        bool
	abandoned  bool
	completed  bool
}

// NewTeeStream wraps st so that complete, error-free streams within maxBytes
// invoke onComplete with the assembled cache Entry when io.EOF is reached.
func NewTeeStream(st provider.Stream, maxBytes int, onComplete func(*Entry)) provider.Stream {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}
	return &teeStream{
		inner:      st,
		maxBytes:   maxBytes,
		onComplete: onComplete,
	}
}

// Recv reads the next chunk from the underlying stream and tees it if still
// eligible for caching.
func (t *teeStream) Recv() (*provider.Chunk, error) {
	ch, err := t.inner.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			t.handleEOF()
		} else {
			t.abandon()
		}
		return nil, err
	}
	if ch != nil {
		t.recordChunk(ch)
	}
	return ch, nil
}

// Usage returns the underlying stream's usage summary.
func (t *teeStream) Usage() *provider.Usage {
	return t.inner.Usage()
}

// Close closes the underlying stream. If called before io.EOF, caching is
// abandoned so truncated streams are never stored.
func (t *teeStream) Close() error {
	t.mu.Lock()
	if !t.eof {
		t.abandoned = true
		t.chunks = nil
	}
	t.mu.Unlock()
	return t.inner.Close()
}

func (t *teeStream) abandon() {
	t.mu.Lock()
	t.abandoned = true
	t.chunks = nil
	t.mu.Unlock()
}

func (t *teeStream) recordChunk(ch *provider.Chunk) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.abandoned {
		return
	}
	size := estimateChunkBytes(ch)
	if t.totalBytes+size > t.maxBytes {
		t.abandoned = true
		t.chunks = nil
		return
	}
	t.totalBytes += size
	for i := range ch.Choices {
		if fr := ch.Choices[i].FinishReason; fr != nil {
			t.sawFinish = true
			if t.finishRsn == "" {
				t.finishRsn = *fr
			}
		}
	}
	t.chunks = append(t.chunks, cloneChunk(ch))
}

func (t *teeStream) handleEOF() {
	t.mu.Lock()
	t.eof = true
	if t.abandoned || !t.sawFinish || len(t.chunks) == 0 || t.completed || t.onComplete == nil {
		t.mu.Unlock()
		return
	}
	t.completed = true
	chunks := t.chunks
	finishRsn := t.finishRsn
	t.mu.Unlock()

	var usageCopy *provider.Usage
	if u := t.inner.Usage(); u != nil {
		cp := *u
		usageCopy = &cp
	}

	entry := &Entry{
		Version:      Version,
		Model:        chunks[0].Model,
		Created:      chunks[0].Created,
		FinishReason: finishRsn,
		Usage:        usageCopy,
		Chunks:       chunks,
	}
	t.onComplete(entry)
}

func estimateChunkBytes(ch *provider.Chunk) int {
	n := 64 + len(ch.ID) + len(ch.Model)
	for i := range ch.Choices {
		c := &ch.Choices[i]
		n += len(c.Delta.Role) + len(c.Delta.Content) + 16
		for j := range c.Delta.ToolCalls {
			tc := &c.Delta.ToolCalls[j]
			n += len(tc.ID) + len(tc.Type) + len(tc.Function.Name) + len(tc.Function.Arguments) + 16
		}
	}
	return n
}

func cloneChunk(ch *provider.Chunk) provider.Chunk {
	cp := *ch
	if ch.Usage != nil {
		u := *ch.Usage
		cp.Usage = &u
	}
	if len(ch.Choices) > 0 {
		cp.Choices = make([]provider.ChunkChoice, len(ch.Choices))
		for i := range ch.Choices {
			c := ch.Choices[i]
			if c.FinishReason != nil {
				fr := *c.FinishReason
				c.FinishReason = &fr
			}
			if len(c.Delta.ToolCalls) > 0 {
				tcs := make([]provider.ToolCall, len(c.Delta.ToolCalls))
				for j := range c.Delta.ToolCalls {
					tc := c.Delta.ToolCalls[j]
					if tc.Index != nil {
						idx := *tc.Index
						tc.Index = &idx
					}
					tcs[j] = tc
				}
				c.Delta.ToolCalls = tcs
			}
			cp.Choices[i] = c
		}
	}
	return cp
}
