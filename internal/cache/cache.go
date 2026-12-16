// Package cache implements L1 exact response caching in Redis, canonical
// request key generation, and stream/non-stream replay for Tachyon.
package cache

import (
	"log/slog"
	"strings"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/provider"
)

// Version is the current cache key and envelope format version.
const Version = 1

// DefaultMaxBodyBytes is the default maximum serialized response size cached
// in L1 (1 MiB).
const DefaultMaxBodyBytes = 1 << 20

// DefaultSingleflightWait is the default maximum time a coalesced follower
// waits on an in-flight miss before calling upstream directly.
const DefaultSingleflightWait = 5 * time.Second

// HeaderCacheStatus is the response header reporting cache hit status.
const HeaderCacheStatus = "X-Tachyon-Cache"

// StatusHitL1 is the X-Tachyon-Cache header value for an L1 Redis hit.
const StatusHitL1 = "hit-l1"

// Entry is the serialized envelope stored in L1 for both streaming and
// non-streaming completions.
type Entry struct {
	Version      int              `json:"version"`
	Model        string           `json:"model"`
	Created      int64            `json:"created"`
	FinishReason string           `json:"finish_reason,omitempty"`
	Usage        *provider.Usage  `json:"usage,omitempty"`
	Chunks       []provider.Chunk `json:"chunks"`
}

// Options configures L1 cache behavior.
type Options struct {
	TTL              time.Duration
	MaxBodyBytes     int
	MaxTemp          *float64
	AllowImages      bool
	ReplayDelay      time.Duration
	SingleflightWait time.Duration
	Logger           *slog.Logger
	Clock            func() time.Time
}

func (o Options) withDefaults() Options {
	if o.TTL <= 0 {
		o.TTL = 5 * time.Minute
	}
	if o.MaxBodyBytes <= 0 {
		o.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if o.SingleflightWait <= 0 {
		o.SingleflightWait = DefaultSingleflightWait
	}
	if o.Clock == nil {
		o.Clock = time.Now
	}
	return o
}

// Namespace returns the cache isolation namespace for the given principal.
// Caches are never shared across tenants unless CacheNamespace is explicitly set.
func Namespace(p *auth.Principal) string {
	if p == nil {
		return ""
	}
	if p.CacheNamespace != "" {
		return p.CacheNamespace
	}
	return p.KeyID
}

// Cacheable reports whether req is eligible for L1 caching given the client's
// Cache-Control header and cache options.
func Cacheable(req *provider.ChatRequest, cacheControl string, opts Options) bool {
	if req == nil {
		return false
	}
	if req.N != nil && *req.N > 1 {
		return false
	}
	if hasNoCacheDirective(cacheControl) {
		return false
	}
	if opts.MaxTemp != nil && req.Temperature != nil && *req.Temperature > *opts.MaxTemp {
		return false
	}
	if !opts.AllowImages && hasImageContent(req.Messages) {
		return false
	}
	return true
}

func hasNoCacheDirective(header string) bool {
	if header == "" {
		return false
	}
	for part := range strings.SplitSeq(header, ",") {
		dir := strings.ToLower(strings.TrimSpace(part))
		if idx := strings.IndexByte(dir, '='); idx >= 0 {
			dir = strings.TrimSpace(dir[:idx])
		}
		if dir == "no-cache" || dir == "no-store" {
			return true
		}
	}
	return false
}

func hasImageContent(msgs []provider.Message) bool {
	for i := range msgs {
		if !msgs[i].Content.IsParts() {
			continue
		}
		for _, p := range msgs[i].Content.Parts() {
			if p.Type == "image_url" || p.ImageURL != nil {
				return true
			}
		}
	}
	return false
}

// EntryFromResponse converts a non-streaming ChatResponse into a cache Entry
// so that stream and non-stream requests can share cached entries.
func EntryFromResponse(resp *provider.ChatResponse) *Entry {
	if resp == nil {
		return nil
	}
	chunks := make([]provider.Chunk, 0, len(resp.Choices)+1)
	var finishReason string
	for i := range resp.Choices {
		ch := &resp.Choices[i]
		if ch.FinishReason != nil && finishReason == "" {
			finishReason = *ch.FinishReason
		}
		var fr *string
		if ch.FinishReason != nil {
			s := *ch.FinishReason
			fr = &s
		}
		chunks = append(chunks, provider.Chunk{
			ID:      resp.ID,
			Object:  "chat.completion.chunk",
			Created: resp.Created,
			Model:   resp.Model,
			Choices: []provider.ChunkChoice{
				{
					Index: ch.Index,
					Delta: provider.Delta{
						Role:      ch.Message.Role,
						Content:   ch.Message.Content.Text(),
						ToolCalls: ch.Message.ToolCalls,
					},
					FinishReason: fr,
				},
			},
		})
	}
	var usageCopy *provider.Usage
	if resp.Usage != nil {
		u := *resp.Usage
		usageCopy = &u
		if len(chunks) > 0 {
			chunks[len(chunks)-1].Usage = usageCopy
		} else {
			chunks = append(chunks, provider.Chunk{
				ID:      resp.ID,
				Object:  "chat.completion.chunk",
				Created: resp.Created,
				Model:   resp.Model,
				Usage:   usageCopy,
			})
		}
	}
	return &Entry{
		Version:      Version,
		Model:        resp.Model,
		Created:      resp.Created,
		FinishReason: finishReason,
		Usage:        usageCopy,
		Chunks:       chunks,
	}
}
