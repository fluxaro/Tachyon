package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/stream"
	"github.com/fluxaro/tachyon/internal/telemetry"
)

const (
	cacheStatusMiss   = "miss"
	cacheStatusBypass = "bypass"
)

func (s *Server) activeCacheConfig() config.CacheConfig {
	if s.cacheCfgFn != nil {
		return s.cacheCfgFn()
	}
	return config.CacheConfig{
		L1Enabled: s.l1 != nil,
		L2Enabled: s.l2 != nil,
	}
}

func isCacheDisabledForPrincipal(pr *auth.Principal) bool {
	if pr == nil || pr.Metadata == nil {
		return false
	}
	switch v := pr.Metadata["cache"].(type) {
	case string:
		return strings.EqualFold(strings.TrimSpace(v), "off") || strings.EqualFold(strings.TrimSpace(v), "false")
	case bool:
		return !v
	default:
		return false
	}
}

func isL2EnabledForPrincipal(pr *auth.Principal) bool {
	if isCacheDisabledForPrincipal(pr) {
		return false
	}
	if pr == nil || pr.Metadata == nil {
		return true
	}
	switch v := pr.Metadata["l2"].(type) {
	case string:
		return !strings.EqualFold(strings.TrimSpace(v), "off") && !strings.EqualFold(strings.TrimSpace(v), "false")
	case bool:
		return v
	default:
		return true
	}
}

// lookupCache executes pipeline step 4 (L1 exact lookup, then L2 semantic
// lookup if eligible). When it returns true, the response has already been
// replayed to w and settled.
func (p *chatPipeline) lookupCache(w http.ResponseWriter, r *http.Request) bool {
	ctx, span := telemetry.StartSpan(r.Context(), p.srv.tracer, "cache")
	defer span.End()

	cfg := p.srv.activeCacheConfig()
	if p.hasPrincipal && isCacheDisabledForPrincipal(p.principal) {
		p.cacheStatus = cacheStatusBypass
		p.srv.metrics.RecordCache("all", "bypass")
		return false
	}

	l1Active := cfg.L1Enabled && p.srv.l1 != nil
	l2Active := cfg.L2Enabled && p.srv.l2 != nil
	if !l1Active && !l2Active {
		p.cacheStatus = cacheStatusBypass
		p.srv.metrics.RecordCache("all", "bypass")
		return false
	}

	cc := r.Header.Get("Cache-Control")
	ns := cache.Namespace(p.principal)

	var l1Eligible bool
	if l1Active && cache.Cacheable(p.req, cc, cache.Options{}) {
		l1Eligible = true
		if key, err := cache.CanonicalKey(ns, p.publicModel, p.req); err == nil {
			p.l1Key = key
			if entry, hit := p.srv.l1.Get(ctx, key); hit {
				p.srv.metrics.RecordCache("l1", "hit")
				p.serveCacheHit(w, r, entry, cache.StatusHitL1, "l1", 0)
				return true
			}
			p.srv.metrics.RecordCache("l1", "miss")
		}
	}

	if l2Active && cache.L2Eligible(p.req, cc, isL2EnabledForPrincipal(p.principal), cache.L2Options{}) {
		p.l2Eligible = true
		if res, hit := p.srv.l2.Lookup(ctx, ns, p.publicModel, p.req); hit {
			p.srv.metrics.RecordCache("l2", "hit")
			p.serveCacheHit(w, r, res.Entry, cache.StatusHitL2, "l2", res.Similarity)
			return true
		}
		p.srv.metrics.RecordCache("l2", "miss")
	}

	if !l1Eligible && !p.l2Eligible {
		p.cacheStatus = cacheStatusBypass
		p.srv.metrics.RecordCache("all", "bypass")
	} else {
		p.cacheStatus = cacheStatusMiss
	}
	return false
}

func (p *chatPipeline) serveCacheHit(
	w http.ResponseWriter,
	r *http.Request,
	entry *cache.Entry,
	headerStatus string,
	telemetryCache string,
	similarity float64,
) {
	p.cacheStatus = headerStatus
	p.cacheHit = telemetryCache
	p.actualUsage = entry.Usage

	w.Header().Set(cache.HeaderCacheStatus, headerStatus)
	if headerStatus == cache.StatusHitL2 {
		w.Header().Set(cache.HeaderCacheSimilarity, strconv.FormatFloat(similarity, 'f', 4, 64))
	}

	if !p.req.Stream {
		resp := privacy.RehydrateResponse(cache.ReplayResponse(entry, p.publicModel), p.mapping)
		for _, c := range resp.Choices {
			p.producedChars += len(c.Message.Content.Text())
		}
		p.settle(r.Context())

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}

	clientIncludeUsage := p.req.StreamOptions != nil && p.req.StreamOptions.IncludeUsage
	meter := stream.NewMeter(p.srv.clock)

	var baseStream provider.Stream
	if headerStatus == cache.StatusHitL2 {
		baseStream = cache.ReplayStreamL2(r.Context(), entry, p.publicModel, cache.L2Options{})
	} else {
		baseStream = cache.ReplayStream(r.Context(), entry, p.publicModel, 0)
	}
	defer func() { _ = baseStream.Close() }()

	st := baseStream
	if p.mapping != nil && p.mapping.Len() > 0 {
		st = privacy.WrapStream(baseStream, p.mapping)
	}

	sw := stream.NewWriter(w)
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			_ = sw.WriteDone()
			break
		}
		if err != nil {
			p.srv.writeSSEError(sw, err)
			_ = sw.WriteDone()
			p.settle(r.Context())
			return
		}
		for _, c := range ch.Choices {
			p.producedChars += len(c.Delta.Content)
		}
		if !clientIncludeUsage && len(ch.Choices) == 0 && ch.Usage != nil {
			continue
		}
		if err := writeChunkSSE(sw, ch, p.publicModel, clientIncludeUsage, meter); err != nil {
			p.settle(r.Context())
			return
		}
	}
	p.settle(r.Context())
}

// cacheWriteResponse stores a completed non-streaming response (in placeholder
// form, before rehydration) into L1 and enqueues an async L2 write if eligible.
func (p *chatPipeline) cacheWriteResponse(ctx context.Context, placeholderResp *provider.ChatResponse) {
	if placeholderResp == nil || (p.l1Key == "" && !p.l2Eligible) {
		return
	}
	entry := cache.EntryFromResponse(placeholderResp)
	if entry == nil {
		return
	}
	if p.l1Key != "" && p.srv.l1 != nil {
		p.srv.l1.Set(ctx, p.l1Key, entry)
	}
	if p.l2Eligible && p.srv.l2 != nil {
		p.srv.l2.EnqueueWrite(cache.Namespace(p.principal), p.publicModel, p.req, entry)
	}
}

// wrapStreamForCache wraps the pre-rehydration stream with a non-blocking tee
// when L1 or L2 caching is active for this request.
func (p *chatPipeline) wrapStreamForCache(reqCtx context.Context, first *provider.Chunk, rest provider.Stream) provider.Stream {
	var base provider.Stream = &prependChunkStream{first: first, rest: rest}
	if p.l1Key != "" || p.l2Eligible {
		ns := cache.Namespace(p.principal)
		reqCopy := p.req
		model := p.publicModel
		l1Key := p.l1Key
		l2Elig := p.l2Eligible
		l1 := p.srv.l1
		l2 := p.srv.l2
		base = cache.NewTeeStream(base, cache.DefaultMaxBodyBytes, func(entry *cache.Entry) {
			if l1Key != "" && l1 != nil {
				writeCtx, cancel := context.WithTimeout(context.WithoutCancel(reqCtx), cache.DefaultSingleflightWait)
				l1.Set(writeCtx, l1Key, entry)
				cancel()
			}
			if l2Elig && l2 != nil {
				l2.EnqueueWrite(ns, model, reqCopy, entry)
			}
		})
	}
	if p.mapping == nil || p.mapping.Len() == 0 {
		return base
	}
	return privacy.WrapStream(base, p.mapping)
}
