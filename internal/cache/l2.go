package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

const (
	// StatusHitL2 is the X-Tachyon-Cache header value for an L2 semantic hit.
	StatusHitL2 = "hit-l2"
	// HeaderCacheSimilarity is the response header reporting cosine similarity on an L2 hit.
	HeaderCacheSimilarity = "X-Tachyon-Cache-Similarity"

	// DefaultL2Threshold is the minimum cosine similarity for an L2 hit.
	DefaultL2Threshold = 0.96
	// DefaultL2DedupThreshold skips inserting rows when a nearly identical vector exists.
	DefaultL2DedupThreshold = 0.995
	// DefaultL2EfSearch is the HNSW ef_search parameter set per lookup transaction.
	DefaultL2EfSearch = 64
	// DefaultL2LookupBudget is the maximum wall time allowed for L2 embed + query.
	DefaultL2LookupBudget = 1 * time.Second
	// DefaultL2ReplayTokensPerSec is the default pacing rate for L2 stream replay.
	DefaultL2ReplayTokensPerSec = 60.0
	// DefaultL2WriteQueueSize is the bounded async write queue capacity.
	DefaultL2WriteQueueSize = 256
	// DefaultL2JanitorInterval is how often expired semantic_cache rows are pruned.
	DefaultL2JanitorInterval = 1 * time.Hour
	// DefaultL2JanitorBatchSize is the batch size for deleting expired rows.
	DefaultL2JanitorBatchSize = 1000
	// DefaultL2MaxTemp is the maximum temperature eligible for L2 caching.
	DefaultL2MaxTemp = 0.2
)

// SemanticStore is the consumer-side Postgres interface used by L2.
type SemanticStore interface {
	LookupSemantic(ctx context.Context, namespace, model string, paramsHash []byte, embedding []float32, efSearch int) (*store.SemanticHit, error)
	InsertSemantic(ctx context.Context, entry *store.SemanticCacheEntry, dedupThreshold float64) (bool, error)
	DeleteExpiredSemantic(ctx context.Context, batchSize int) (int64, error)
}

// L2Options configures L2 semantic caching, async writes, janitor, and replay.
type L2Options struct {
	Threshold                float64
	DedupThreshold           float64
	EfSearch                 int
	TTL                      time.Duration
	LookupBudget             time.Duration
	AssumeDefaultTemperature bool
	ReplayTokensPerSec       float64
	WriteQueueSize           int
	JanitorInterval          time.Duration
	JanitorBatchSize         int
	Logger                   *slog.Logger
	Clock                    func() time.Time
	Rand                     func() float64
	Sleep                    func(context.Context, time.Duration) error
}

func (o L2Options) withDefaults() L2Options {
	if o.Threshold <= 0 {
		o.Threshold = DefaultL2Threshold
	}
	if o.DedupThreshold <= 0 {
		o.DedupThreshold = DefaultL2DedupThreshold
	}
	if o.EfSearch <= 0 {
		o.EfSearch = DefaultL2EfSearch
	}
	if o.TTL <= 0 {
		o.TTL = 24 * time.Hour
	}
	if o.LookupBudget <= 0 {
		o.LookupBudget = DefaultL2LookupBudget
	}
	if o.ReplayTokensPerSec <= 0 {
		o.ReplayTokensPerSec = DefaultL2ReplayTokensPerSec
	}
	if o.WriteQueueSize <= 0 {
		o.WriteQueueSize = DefaultL2WriteQueueSize
	}
	if o.JanitorInterval <= 0 {
		o.JanitorInterval = DefaultL2JanitorInterval
	}
	if o.JanitorBatchSize <= 0 {
		o.JanitorBatchSize = DefaultL2JanitorBatchSize
	}
	if o.Clock == nil {
		o.Clock = time.Now
	}
	if o.Rand == nil {
		o.Rand = rand.Float64 //nolint:gosec // non-crypto PRNG for replay jitter
	}
	if o.Sleep == nil {
		o.Sleep = sleepWithContext
	}
	return o
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	select {
	case <-timer.C:
		return nil
	case <-done:
		return ctx.Err()
	}
}

// L2Eligible reports whether req is eligible for L2 semantic cache lookup/write.
// Eligibility requires: principalL2Enabled, n == 1, no no-cache/no-store directive,
// no tools/tool_choice, no images, and temperature <= 0.2 (unset counts as 1.0
// unless opts.AssumeDefaultTemperature is true).
func L2Eligible(req *provider.ChatRequest, cacheControl string, principalL2Enabled bool, opts L2Options) bool {
	if req == nil || !principalL2Enabled {
		return false
	}
	if req.N != nil && *req.N != 1 {
		return false
	}
	if hasNoCacheDirective(cacheControl) {
		return false
	}
	if hasToolsOrChoice(req) {
		return false
	}
	if hasImageContent(req.Messages) {
		return false
	}
	if req.Temperature != nil {
		if *req.Temperature > DefaultL2MaxTemp {
			return false
		}
	} else if !opts.AssumeDefaultTemperature {
		return false
	}
	return true
}

func hasToolsOrChoice(req *provider.ChatRequest) bool {
	if isPresentJSON(req.Tools) || isPresentJSON(req.ToolChoice) {
		return true
	}
	return false
}

func isPresentJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// ParamsHash computes a SHA-256 hash of non-textual generation parameters so
// semantically similar prompts with different max_tokens, response_format, etc.
// never collide in semantic_cache.
func ParamsHash(req *provider.ChatRequest) ([]byte, error) {
	if req == nil {
		return nil, errors.New("cache: nil request for params hash")
	}

	params := struct {
		Temperature    *float64                   `json:"temperature,omitempty"`
		TopP           *float64                   `json:"top_p,omitempty"`
		MaxTokens      *int                       `json:"max_tokens,omitempty"`
		Stop           json.RawMessage            `json:"stop,omitempty"`
		ResponseFormat json.RawMessage            `json:"response_format,omitempty"`
		N              *int                       `json:"n,omitempty"`
		Extra          map[string]json.RawMessage `json:"extra,omitempty"`
	}{
		Temperature:    req.Temperature,
		TopP:           req.TopP,
		MaxTokens:      req.MaxTokens,
		Stop:           req.Stop,
		ResponseFormat: req.ResponseFormat,
		N:              req.N,
	}

	if len(req.Extra) > 0 {
		filtered := make(map[string]json.RawMessage, len(req.Extra))
		maps.Copy(filtered, req.Extra)
		delete(filtered, "stream")
		delete(filtered, "stream_options")
		delete(filtered, "user")
		if len(filtered) > 0 {
			params.Extra = filtered
		}
	}

	raw, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	if err := writeCanonical(&buf, decoded); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(buf.Bytes())
	return sum[:], nil
}

// L2Result holds a semantic cache hit entry and its cosine similarity score.
type L2Result struct {
	Entry      *Entry
	Similarity float64
}

type l2WriteItem struct {
	namespace   string
	publicModel string
	req         *provider.ChatRequest
	entry       *Entry
}

// L2 manages pgvector semantic cache lookups, bounded async writes, and
// periodic expiration cleanup.
type L2 struct {
	store    SemanticStore
	embedder *Embedder
	opts     L2Options

	writeCh chan l2WriteItem
	dropped atomic.Int64

	mu        sync.Mutex
	closed    bool
	stopCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// NewL2 creates an L2 semantic cache and starts its bounded async write worker
// and hourly expiration janitor. Call Close to shut down both goroutines.
func NewL2(s SemanticStore, embedder *Embedder, opts L2Options) *L2 {
	o := opts.withDefaults()
	l := &L2{
		store:    s,
		embedder: embedder,
		opts:     o,
		writeCh:  make(chan l2WriteItem, o.WriteQueueSize),
		stopCh:   make(chan struct{}),
	}
	l.wg.Add(2)
	go l.writeWorker()
	go l.janitorLoop()
	return l
}

// Lookup embeds the redacted conversation in req and queries semantic_cache
// within LookupBudget (default 1s). Any error or timeout fails open as a miss.
func (l *L2) Lookup(ctx context.Context, namespace, publicModel string, req *provider.ChatRequest) (*L2Result, bool) {
	if l == nil || l.store == nil || l.embedder == nil || req == nil {
		return nil, false
	}

	budgetCtx, cancel := context.WithTimeout(ctx, l.opts.LookupBudget)
	defer cancel()

	paramsHash, err := ParamsHash(req)
	if err != nil {
		return nil, false
	}

	vec, err := l.embedder.Embed(budgetCtx, req)
	if err != nil {
		if l.opts.Logger != nil {
			l.opts.Logger.Warn("l2 embed failed; failing open",
				slog.String("model", publicModel),
				slog.String("error", err.Error()),
			)
		}
		return nil, false
	}

	hit, err := l.store.LookupSemantic(budgetCtx, namespace, publicModel, paramsHash, vec, l.opts.EfSearch)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) && l.opts.Logger != nil {
			l.opts.Logger.Warn("l2 lookup failed; failing open",
				slog.String("model", publicModel),
				slog.String("error", err.Error()),
			)
		}
		return nil, false
	}

	if hit.Similarity < l.opts.Threshold {
		return nil, false
	}

	var entry Entry
	if err := json.Unmarshal(hit.Response, &entry); err != nil || entry.Version != Version {
		if err != nil && l.opts.Logger != nil {
			l.opts.Logger.Warn("l2 decode failed; treating as miss",
				slog.String("model", publicModel),
				slog.String("error", err.Error()),
			)
		}
		return nil, false
	}

	return &L2Result{
		Entry:      &entry,
		Similarity: hit.Similarity,
	}, true
}

// EnqueueWrite schedules an async semantic_cache write without blocking the
// request path. If the queue is full or L2 is closed, the write is dropped and
// counted in DroppedWrites().
func (l *L2) EnqueueWrite(namespace, publicModel string, req *provider.ChatRequest, entry *Entry) {
	if l == nil || l.store == nil || l.embedder == nil || req == nil || entry == nil {
		return
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		l.dropped.Add(1)
		return
	}
	select {
	case l.writeCh <- l2WriteItem{
		namespace:   namespace,
		publicModel: publicModel,
		req:         req,
		entry:       entry,
	}:
	default:
		l.dropped.Add(1)
	}
	l.mu.Unlock()
}

// DroppedWrites returns the number of L2 writes dropped due to a full queue
// or writes attempted after Close.
func (l *L2) DroppedWrites() int64 {
	if l == nil {
		return 0
	}
	return l.dropped.Load()
}

// Close stops accepting new writes, drains queued writes, stops the janitor,
// and waits for owned goroutines to exit until ctx expires.
func (l *L2) Close(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.closeOnce.Do(func() {
		l.mu.Lock()
		l.closed = true
		close(l.writeCh)
		l.mu.Unlock()
		close(l.stopCh)
	})

	done := make(chan struct{})
	go func() {
		l.wg.Wait()
		close(done)
	}()

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case <-done:
		return nil
	case <-ctxDone:
		return ctx.Err()
	}
}

func (l *L2) writeWorker() {
	defer l.wg.Done()
	for item := range l.writeCh {
		l.persistItem(item)
	}
}

func (l *L2) persistItem(item l2WriteItem) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	paramsHash, err := ParamsHash(item.req)
	if err != nil {
		return
	}
	vec, err := l.embedder.Embed(ctx, item.req)
	if err != nil {
		if l.opts.Logger != nil {
			l.opts.Logger.Warn("l2 async embed failed",
				slog.String("model", item.publicModel),
				slog.String("error", err.Error()),
			)
		}
		return
	}
	rawResp, err := json.Marshal(item.entry)
	if err != nil {
		return
	}

	var promptToks, compToks int
	if item.entry.Usage != nil {
		promptToks = item.entry.Usage.PromptTokens
		compToks = item.entry.Usage.CompletionTokens
	}

	_, err = l.store.InsertSemantic(ctx, &store.SemanticCacheEntry{
		Namespace:        item.namespace,
		Model:            item.publicModel,
		ParamsHash:       paramsHash,
		Embedding:        vec,
		Response:         rawResp,
		PromptTokens:     promptToks,
		CompletionTokens: compToks,
		ExpiresAt:        l.opts.Clock().Add(l.opts.TTL),
	}, l.opts.DedupThreshold)
	if err != nil && l.opts.Logger != nil {
		l.opts.Logger.Warn("l2 async insert failed",
			slog.String("model", item.publicModel),
			slog.String("error", err.Error()),
		)
	}
}

func (l *L2) janitorLoop() {
	defer l.wg.Done()
	ticker := time.NewTicker(l.opts.JanitorInterval)
	defer ticker.Stop()

	for {
		select {
		case <-l.stopCh:
			return
		case <-ticker.C:
			l.runJanitorOnce()
		}
	}
}

func (l *L2) runJanitorOnce() {
	if l.store == nil {
		return
	}
	for {
		select {
		case <-l.stopCh:
			return
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		deleted, err := l.store.DeleteExpiredSemantic(ctx, l.opts.JanitorBatchSize)
		cancel()
		if err != nil {
			if l.opts.Logger != nil {
				l.opts.Logger.Warn("l2 janitor delete failed", slog.String("error", err.Error()))
			}
			return
		}
		if deleted < int64(l.opts.JanitorBatchSize) {
			return
		}
	}
}

// ReplayStreamL2 returns a pull-based provider.Stream that chunks text by words
// and replays them at ReplayTokensPerSec (default 60) with +-20% jitter,
// honouring ctx cancellation.
func ReplayStreamL2(ctx context.Context, e *Entry, publicModel string, opts L2Options) provider.Stream {
	o := opts.withDefaults()
	chunks := buildPacedChunks(e, publicModel)
	return &pacedReplayStream{
		ctx:          ctx,
		chunks:       chunks,
		usage:        e.Usage,
		tokensPerSec: o.ReplayTokensPerSec,
		rng:          o.Rand,
		sleep:        o.Sleep,
	}
}

func buildPacedChunks(e *Entry, publicModel string) []provider.Chunk {
	if e == nil {
		return nil
	}
	resp := ReplayResponse(e, publicModel)
	if resp == nil || len(resp.Choices) == 0 {
		return nil
	}

	// If the response has tool calls or no text content, fall back to the
	// stored chunks directly with model rewritten.
	if len(resp.Choices[0].Message.ToolCalls) > 0 || resp.Choices[0].Message.Content.Text() == "" {
		out := make([]provider.Chunk, len(e.Chunks))
		for i := range e.Chunks {
			out[i] = cloneChunk(&e.Chunks[i])
			if publicModel != "" {
				out[i].Model = publicModel
			}
		}
		return out
	}

	words := splitWordsPreservingSpaces(resp.Choices[0].Message.Content.Text())
	chunks := make([]provider.Chunk, 0, len(words)+1)

	for i, w := range words {
		delta := provider.Delta{Content: w}
		if i == 0 {
			delta.Role = resp.Choices[0].Message.Role
		}
		chunks = append(chunks, provider.Chunk{
			ID:      resp.ID,
			Object:  "chat.completion.chunk",
			Created: resp.Created,
			Model:   resp.Model,
			Choices: []provider.ChunkChoice{
				{
					Index: resp.Choices[0].Index,
					Delta: delta,
				},
			},
		})
	}

	var usageCopy *provider.Usage
	if resp.Usage != nil {
		u := *resp.Usage
		usageCopy = &u
	}
	chunks = append(chunks, provider.Chunk{
		ID:      resp.ID,
		Object:  "chat.completion.chunk",
		Created: resp.Created,
		Model:   resp.Model,
		Choices: []provider.ChunkChoice{
			{
				Index:        resp.Choices[0].Index,
				FinishReason: resp.Choices[0].FinishReason,
			},
		},
		Usage: usageCopy,
	})
	return chunks
}

func splitWordsPreservingSpaces(s string) []string {
	if s == "" {
		return nil
	}
	var parts []string
	start := 0
	inSpace := false
	for i, r := range s {
		sp := unicode.IsSpace(r)
		if i > 0 && !sp && inSpace {
			parts = append(parts, s[start:i])
			start = i
		}
		inSpace = sp
	}
	if start < len(s) {
		parts = append(parts, s[start:])
	}
	return parts
}

type pacedReplayStream struct {
	ctx          context.Context
	chunks       []provider.Chunk
	usage        *provider.Usage
	tokensPerSec float64
	rng          func() float64
	sleep        func(context.Context, time.Duration) error

	mu     sync.Mutex
	pos    int
	eof    bool
	closed bool
}

func (p *pacedReplayStream) Recv() (*provider.Chunk, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, io.EOF
	}
	if p.pos >= len(p.chunks) {
		p.eof = true
		p.mu.Unlock()
		return nil, io.EOF
	}
	idx := p.pos
	p.pos++
	p.mu.Unlock()

	if p.ctx != nil {
		if err := p.ctx.Err(); err != nil {
			return nil, err
		}
	}

	if idx > 0 && p.tokensPerSec > 0 {
		baseSec := 1.0 / p.tokensPerSec
		// +-20% jitter: multiplier in [0.8, 1.2).
		jitter := 0.8 + 0.4*p.rng()
		delay := time.Duration(baseSec * jitter * float64(time.Second))
		if err := p.sleep(p.ctx, delay); err != nil {
			return nil, err
		}
	}

	ch := cloneChunk(&p.chunks[idx])
	return &ch, nil
}

func (p *pacedReplayStream) Usage() *provider.Usage {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.eof || p.usage == nil {
		return nil
	}
	u := *p.usage
	return &u
}

func (p *pacedReplayStream) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return nil
}
