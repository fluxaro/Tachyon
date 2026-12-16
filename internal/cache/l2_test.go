package cache_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

type fakeEmbedProvider struct {
	name    string
	dim     int
	delay   time.Duration
	err     error
	calls   atomic.Int32
	lastTxt atomic.Value
}

func (f *fakeEmbedProvider) Name() string { return f.name }

func (f *fakeEmbedProvider) Chat(_ context.Context, _ *provider.ChatRequest) (*provider.ChatResponse, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeEmbedProvider) ChatStream(_ context.Context, _ *provider.ChatRequest) (provider.Stream, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeEmbedProvider) Embed(ctx context.Context, req *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	f.calls.Add(1)
	if len(req.Input) > 0 {
		f.lastTxt.Store(req.Input[0])
	}
	if f.delay > 0 {
		timer := time.NewTimer(f.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	vec := make([]float32, f.dim)
	if len(vec) > 0 {
		vec[0] = 1.0
	}
	return &provider.EmbedResponse{
		Data: []provider.Embedding{{Index: 0, Embedding: vec}},
	}, nil
}

type fakeEmbedPlanner struct {
	targets []cache.EmbedTarget
}

func (p *fakeEmbedPlanner) PlanEmbed(_ string) ([]cache.EmbedTarget, error) {
	return p.targets, nil
}

type fakeSemanticStore struct {
	mu           sync.Mutex
	lookupHit    *store.SemanticHit
	lookupErr    error
	insertBlock  chan struct{}
	insertCalls  atomic.Int32
	deleteCalls  atomic.Int32
	lastInserted *store.SemanticCacheEntry
}

func (s *fakeSemanticStore) LookupSemantic(_ context.Context, _, _ string, _ []byte, _ []float32, _ int) (*store.SemanticHit, error) {
	if s.lookupErr != nil {
		return nil, s.lookupErr
	}
	if s.lookupHit == nil {
		return nil, store.ErrNotFound
	}
	return s.lookupHit, nil
}

func (s *fakeSemanticStore) InsertSemantic(ctx context.Context, entry *store.SemanticCacheEntry, _ float64) (bool, error) {
	s.insertCalls.Add(1)
	if s.insertBlock != nil {
		select {
		case <-s.insertBlock:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	s.mu.Lock()
	s.lastInserted = entry
	s.mu.Unlock()
	return true, nil
}

func (s *fakeSemanticStore) DeleteExpiredSemantic(_ context.Context, _ int) (int64, error) {
	s.deleteCalls.Add(1)
	return 0, nil
}

func TestL2Eligibility(t *testing.T) {
	t.Parallel()

	t01 := 0.1
	t02 := 0.2
	t05 := 0.5
	n1 := 1
	n2 := 2

	tests := []struct {
		name      string
		req       *provider.ChatRequest
		cc        string
		principal bool
		opts      cache.L2Options
		want      bool
	}{
		{
			name:      "nil request",
			req:       nil,
			principal: true,
			want:      false,
		},
		{
			name:      "principal l2 disabled",
			req:       &provider.ChatRequest{Temperature: &t01},
			principal: false,
			want:      false,
		},
		{
			name:      "unset temperature ineligible by default",
			req:       &provider.ChatRequest{Model: "m"},
			principal: true,
			want:      false,
		},
		{
			name:      "unset temperature eligible when AssumeDefaultTemperature",
			req:       &provider.ChatRequest{Model: "m"},
			principal: true,
			opts:      cache.L2Options{AssumeDefaultTemperature: true},
			want:      true,
		},
		{
			name:      "temperature 0.2 eligible",
			req:       &provider.ChatRequest{Model: "m", Temperature: &t02, N: &n1},
			principal: true,
			want:      true,
		},
		{
			name:      "temperature 0.5 ineligible",
			req:       &provider.ChatRequest{Model: "m", Temperature: &t05},
			principal: true,
			want:      false,
		},
		{
			name:      "n > 1 ineligible",
			req:       &provider.ChatRequest{Model: "m", Temperature: &t01, N: &n2},
			principal: true,
			want:      false,
		},
		{
			name:      "tools ineligible",
			req:       &provider.ChatRequest{Model: "m", Temperature: &t01, Tools: json.RawMessage(`[{"type":"function"}]`)},
			principal: true,
			want:      false,
		},
		{
			name:      "tool_choice ineligible",
			req:       &provider.ChatRequest{Model: "m", Temperature: &t01, ToolChoice: json.RawMessage(`"auto"`)},
			principal: true,
			want:      false,
		},
		{
			name: "images ineligible",
			req: &provider.ChatRequest{
				Model:       "m",
				Temperature: &t01,
				Messages: []provider.Message{{
					Role:    "user",
					Content: provider.NewPartsContent(provider.ContentPart{Type: "image_url", ImageURL: &provider.ImageURL{URL: "https://example.com/x.png"}}),
				}},
			},
			principal: true,
			want:      false,
		},
		{
			name:      "no-cache ineligible",
			req:       &provider.ChatRequest{Model: "m", Temperature: &t01},
			cc:        "no-cache",
			principal: true,
			want:      false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, cache.L2Eligible(tc.req, tc.cc, tc.principal, tc.opts))
		})
	}
}

func TestCanonicalEmbedText(t *testing.T) {
	t.Parallel()

	msgs := []provider.Message{
		{Role: "system", Content: provider.NewTextContent("sys rule")},
	}
	for i := 1; i <= 10; i++ {
		msgs = append(msgs, provider.Message{
			Role:    "user",
			Content: provider.NewTextContent(fmt.Sprintf("msg-%d", i)),
		})
	}
	got := cache.CanonicalEmbedText(msgs)
	assert.Contains(t, got, "system: sys rule")
	assert.NotContains(t, got, "msg-4")
	assert.Contains(t, got, "msg-5")
	assert.Contains(t, got, "msg-10")

	// Truncation to 4000 runes.
	long := cache.CanonicalEmbedText([]provider.Message{
		{Role: "user", Content: provider.NewTextContent(strings.Repeat("a", 5000))},
	})
	assert.Len(t, long, cache.MaxEmbedTextRunes)
}

func TestEmbedderDimensionMismatch(t *testing.T) {
	t.Parallel()

	prov := &fakeEmbedProvider{name: "ollama", dim: 768}
	emb := cache.NewEmbedder(
		&fakeEmbedPlanner{targets: []cache.EmbedTarget{{ProviderName: "ollama", Provider: prov, UpstreamModel: "nomic-embed-text"}}},
		nil,
		cache.EmbedOptions{Model: "embed", ExpectedDim: 1536},
	)
	err := emb.SelfCheck(context.Background())
	require.ErrorIs(t, err, cache.ErrDimensionMismatch)
	assert.Contains(t, err.Error(), "768")
	assert.Contains(t, err.Error(), "1536")
}

func TestL2FailOpenOnSlowEmbedder(t *testing.T) {
	t.Parallel()

	slowProv := &fakeEmbedProvider{name: "openai", dim: 1536, delay: 5 * time.Second}
	emb := cache.NewEmbedder(
		&fakeEmbedPlanner{targets: []cache.EmbedTarget{{ProviderName: "openai", Provider: slowProv, UpstreamModel: "text-embedding-3-small"}}},
		nil,
		cache.EmbedOptions{Model: "embed", Timeout: 2 * time.Second, ExpectedDim: 1536},
	)
	st := &fakeSemanticStore{}
	l2 := cache.NewL2(st, emb, cache.L2Options{
		LookupBudget:    100 * time.Millisecond,
		JanitorInterval: time.Hour,
	})
	defer func() { require.NoError(t, l2.Close(context.Background())) }()

	start := time.Now()
	res, hit := l2.Lookup(context.Background(), "ns", "gpt-4o", &provider.ChatRequest{
		Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("hello")}},
	})
	elapsed := time.Since(start)
	assert.False(t, hit)
	assert.Nil(t, res)
	assert.Less(t, elapsed, time.Second)
}

func TestL2AsyncWriteDropWhenQueueFull(t *testing.T) {
	t.Parallel()

	prov := &fakeEmbedProvider{name: "openai", dim: 1536}
	emb := cache.NewEmbedder(
		&fakeEmbedPlanner{targets: []cache.EmbedTarget{{ProviderName: "openai", Provider: prov, UpstreamModel: "text-embedding-3-small"}}},
		nil,
		cache.EmbedOptions{Model: "embed", ExpectedDim: 1536},
	)
	st := &fakeSemanticStore{insertBlock: make(chan struct{})}
	l2 := cache.NewL2(st, emb, cache.L2Options{
		WriteQueueSize:  2,
		JanitorInterval: time.Hour,
	})

	req := &provider.ChatRequest{
		Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("hello")}},
	}
	entry := &cache.Entry{Version: cache.Version, Model: "m"}

	// Fire 20 writes while the worker is blocked on the first item.
	for range 20 {
		l2.EnqueueWrite("ns", "m", req, entry)
	}
	assert.Greater(t, l2.DroppedWrites(), int64(0))

	close(st.insertBlock)
	require.NoError(t, l2.Close(context.Background()))
}

func TestL2ReplayPacingWithFakeClock(t *testing.T) {
	t.Parallel()

	stop := "stop"
	entry := &cache.Entry{
		Version: cache.Version,
		Model:   "upstream-m",
		Chunks: []provider.Chunk{
			{
				ID:      "chatcmpl-l2",
				Object:  "chat.completion.chunk",
				Created: 1700000000,
				Model:   "upstream-m",
				Choices: []provider.ChunkChoice{{
					Index:        0,
					Delta:        provider.Delta{Role: "assistant", Content: "one two three four"},
					FinishReason: &stop,
				}},
			},
		},
		Usage: &provider.Usage{PromptTokens: 5, CompletionTokens: 4, TotalTokens: 9},
	}

	var sleeps []time.Duration
	st := cache.ReplayStreamL2(context.Background(), entry, "public-m", cache.L2Options{
		ReplayTokensPerSec: 60,
		Rand:               func() float64 { return 0.5 }, // midpoint -> 1.0x
		Sleep: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})
	defer func() { _ = st.Close() }()

	var out strings.Builder
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		assert.Equal(t, "public-m", ch.Model)
		if len(ch.Choices) > 0 {
			out.WriteString(ch.Choices[0].Delta.Content)
		}
	}
	assert.Equal(t, "one two three four", out.String())
	// 4 word chunks + 1 final finish_reason chunk = 5 chunks -> 4 inter-chunk sleeps.
	require.Len(t, sleeps, 4)
	for _, d := range sleeps {
		assert.InDelta(t, float64(time.Second)/60.0, float64(d), float64(time.Millisecond))
	}
	require.NotNil(t, st.Usage())
	assert.Equal(t, 9, st.Usage().TotalTokens)

	// Verify context cancellation stops paced replay immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stCanceled := cache.ReplayStreamL2(ctx, entry, "public-m", cache.L2Options{
		ReplayTokensPerSec: 60,
	})
	_, err := stCanceled.Recv()
	require.ErrorIs(t, err, context.Canceled)
}
