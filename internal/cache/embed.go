package cache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/fluxaro/tachyon/internal/provider"
)

const (
	// DefaultEmbedTimeout is the per-attempt timeout for L2 embedding calls.
	DefaultEmbedTimeout = 800 * time.Millisecond
	// DefaultEmbedDim is the expected pgvector embedding dimension (1536).
	DefaultEmbedDim = 1536
	// MaxEmbedTextRunes is the maximum character length of canonicalized text
	// sent to the embedding model.
	MaxEmbedTextRunes = 4000
	// MaxEmbedTailMessages is the number of trailing non-system messages
	// included in the canonical embedding text.
	MaxEmbedTailMessages = 6
)

var (
	// ErrDimensionMismatch is returned when an embedding vector's dimension
	// does not match the configured semantic_cache vector column dimension.
	ErrDimensionMismatch = errors.New("cache: embedding dimension mismatch")
	// ErrEmptyEmbeddingText is returned when a conversation yields no text to embed.
	ErrEmptyEmbeddingText = errors.New("cache: empty canonical embedding text")
)

// EmbedTarget represents a resolved upstream provider and model for embeddings.
type EmbedTarget struct {
	ProviderName  string
	Provider      provider.Provider
	UpstreamModel string
}

// EmbedPlanner resolves an embedding model alias to an ordered list of targets.
type EmbedPlanner interface {
	PlanEmbed(model string) ([]EmbedTarget, error)
}

// EmbedPermit represents a circuit-breaker permit for an embedding call.
type EmbedPermit interface {
	Done(err error)
}

// EmbedBreaker checks and records provider health for embedding calls.
type EmbedBreaker interface {
	Allow(providerName string) (EmbedPermit, bool)
}

// EmbedOptions configures an Embedder.
type EmbedOptions struct {
	Model       string
	Timeout     time.Duration
	ExpectedDim int
}

func (o EmbedOptions) withDefaults() EmbedOptions {
	if o.Timeout <= 0 {
		o.Timeout = DefaultEmbedTimeout
	}
	if o.ExpectedDim <= 0 {
		o.ExpectedDim = DefaultEmbedDim
	}
	return o
}

// Embedder computes fixed-dimension embeddings for redacted conversations
// through the configured router model alias.
type Embedder struct {
	planner EmbedPlanner
	breaker EmbedBreaker
	opts    EmbedOptions
}

// NewEmbedder creates an Embedder using planner and optional breaker.
func NewEmbedder(planner EmbedPlanner, breaker EmbedBreaker, opts EmbedOptions) *Embedder {
	return &Embedder{
		planner: planner,
		breaker: breaker,
		opts:    opts.withDefaults(),
	}
}

// SelfCheck performs a startup embedding call and verifies the returned vector
// dimension matches ExpectedDim (1536 by default; e.g. nomic-embed-text 768
// requires a new migration).
func (e *Embedder) SelfCheck(ctx context.Context) error {
	_, err := e.embedText(ctx, "tachyon-l2-selfcheck")
	return err
}

// Embed computes an embedding for the redacted conversation in req.
func (e *Embedder) Embed(ctx context.Context, req *provider.ChatRequest) ([]float32, error) {
	if req == nil {
		return nil, fmt.Errorf("cache: nil request")
	}
	text := CanonicalEmbedText(req.Messages)
	if text == "" {
		return nil, ErrEmptyEmbeddingText
	}
	return e.embedText(ctx, text)
}

func (e *Embedder) embedText(ctx context.Context, text string) ([]float32, error) {
	if e == nil || e.planner == nil {
		return nil, fmt.Errorf("cache: embedder planner not configured")
	}
	if e.opts.Model == "" {
		return nil, fmt.Errorf("cache: l2_embedding_model not configured")
	}

	targets, err := e.planner.PlanEmbed(e.opts.Model)
	if err != nil {
		return nil, fmt.Errorf("cache: plan embedding model %q: %w", e.opts.Model, err)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("cache: no targets for embedding model %q", e.opts.Model)
	}

	var lastErr error
	for _, target := range targets {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var permit EmbedPermit
		if e.breaker != nil {
			var allowed bool
			permit, allowed = e.breaker.Allow(target.ProviderName)
			if !allowed {
				continue
			}
		}

		callCtx, cancel := context.WithTimeout(ctx, e.opts.Timeout)
		resp, err := target.Provider.Embed(callCtx, &provider.EmbedRequest{
			Model: target.UpstreamModel,
			Input: []string{text},
		})
		cancel()

		if err != nil {
			if permit != nil {
				if ctx.Err() == nil {
					permit.Done(err)
				} else {
					permit.Done(nil)
				}
			}
			lastErr = err
			if provider.IsRetryable(err) {
				continue
			}
			return nil, err
		}

		if permit != nil {
			permit.Done(nil)
		}
		if resp == nil || len(resp.Data) == 0 || len(resp.Data[0].Embedding) == 0 {
			lastErr = fmt.Errorf("cache: empty embedding response from %s", target.ProviderName)
			continue
		}
		vec := resp.Data[0].Embedding
		if e.opts.ExpectedDim > 0 && len(vec) != e.opts.ExpectedDim {
			return nil, fmt.Errorf(
				"%w: got %d, expected %d (changing dimension, e.g. nomic-embed-text 768, requires a new migration)",
				ErrDimensionMismatch, len(vec), e.opts.ExpectedDim,
			)
		}
		return vec, nil
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("cache: all embedding targets skipped by circuit breaker")
}

// CanonicalEmbedText builds a canonical string from redacted messages:
// all system messages followed by the last MaxEmbedTailMessages (6) non-system
// messages, truncated to MaxEmbedTextRunes (4000) characters.
func CanonicalEmbedText(msgs []provider.Message) string {
	if len(msgs) == 0 {
		return ""
	}
	var sysMsgs []provider.Message
	var rest []provider.Message
	for i := range msgs {
		if msgs[i].Role == "system" {
			sysMsgs = append(sysMsgs, msgs[i])
		} else {
			rest = append(rest, msgs[i])
		}
	}
	if len(rest) > MaxEmbedTailMessages {
		rest = rest[len(rest)-MaxEmbedTailMessages:]
	}

	var b strings.Builder
	writeMsg := func(m provider.Message) {
		txt := strings.TrimSpace(m.Content.Text())
		if txt == "" {
			return
		}
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(m.Role)
		b.WriteString(": ")
		b.WriteString(txt)
	}

	for _, m := range sysMsgs {
		writeMsg(m)
	}
	for _, m := range rest {
		writeMsg(m)
	}

	out := b.String()
	return truncateRunes(out, MaxEmbedTextRunes)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}
