package cache_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type memStore struct {
	mu     sync.RWMutex
	data   map[string][]byte
	getErr error
	setErr error
	getCnt atomic.Int64
	setCnt atomic.Int64
}

func newMemStore() *memStore {
	return &memStore{data: make(map[string][]byte)}
}

func (m *memStore) Get(_ context.Context, key string) ([]byte, error) {
	m.getCnt.Add(1)
	if m.getErr != nil {
		return nil, m.getErr
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[key]
	if !ok {
		return nil, cache.ErrMiss
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, nil
}

func (m *memStore) Set(_ context.Context, key string, value []byte, _ time.Duration) error {
	m.setCnt.Add(1)
	if m.setErr != nil {
		return m.setErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(value))
	copy(cp, value)
	m.data[key] = cp
	return nil
}

func TestCanonicalKeyProperties(t *testing.T) {
	t.Parallel()

	temp := 0.2
	maxTok := 128

	base := &provider.ChatRequest{
		Model:       "upstream-gpt",
		Messages:    []provider.Message{{Role: "user", Content: provider.NewTextContent("hello")}},
		Temperature: &temp,
		MaxTokens:   &maxTok,
		Tools:       json.RawMessage(`[{"type":"function","function":{"name":"f","parameters":{"b":2,"a":1}}}]`),
		Extra: map[string]json.RawMessage{
			"seed": json.RawMessage(`42`),
			"meta": json.RawMessage(`{"y":2,"x":1.0}`),
		},
	}

	kBase, err := cache.CanonicalKey("ns-1", "gpt-4o", base)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(kBase, "v1:"))

	// Same semantic request with different JSON key order, number representation,
	// and excluded fields (stream, stream_options, user) must produce the exact same key.
	reordered := &provider.ChatRequest{
		Model:         "different-upstream-model",
		Messages:      []provider.Message{{Role: "user", Content: provider.NewTextContent("hello")}},
		Stream:        true,
		StreamOptions: &provider.StreamOptions{IncludeUsage: true},
		User:          "end-user-99",
		Temperature:   &temp,
		MaxTokens:     &maxTok,
		Tools:         json.RawMessage(`[{"function":{"parameters":{"a":1.0,"b":2e0},"name":"f"},"type":"function"}]`),
		Extra: map[string]json.RawMessage{
			"meta": json.RawMessage(`{"x":1,"y":2.0}`),
			"seed": json.RawMessage(`42.0`),
		},
	}
	kReordered, err := cache.CanonicalKey("ns-1", "gpt-4o", reordered)
	require.NoError(t, err)
	assert.Equal(t, kBase, kReordered)

	// Cross-tenant isolation: different namespace must produce different key.
	kOtherNS, err := cache.CanonicalKey("ns-2", "gpt-4o", base)
	require.NoError(t, err)
	assert.NotEqual(t, kBase, kOtherNS)

	// Different public model alias must produce different key.
	kOtherModel, err := cache.CanonicalKey("ns-1", "gpt-4o-mini", base)
	require.NoError(t, err)
	assert.NotEqual(t, kBase, kOtherModel)

	// Semantic parameter changes must produce different keys.
	otherTemp := 0.3
	diffTemp := *base
	diffTemp.Temperature = &otherTemp
	kDiffTemp, err := cache.CanonicalKey("ns-1", "gpt-4o", &diffTemp)
	require.NoError(t, err)
	assert.NotEqual(t, kBase, kDiffTemp)

	diffSeed := *base
	diffSeed.Extra = map[string]json.RawMessage{
		"seed": json.RawMessage(`43`),
		"meta": json.RawMessage(`{"y":2,"x":1.0}`),
	}
	kDiffSeed, err := cache.CanonicalKey("ns-1", "gpt-4o", &diffSeed)
	require.NoError(t, err)
	assert.NotEqual(t, kBase, kDiffSeed)
}

func TestNamespaceIsolation(t *testing.T) {
	t.Parallel()

	p1 := &auth.Principal{KeyID: "key-1"}
	p2 := &auth.Principal{KeyID: "key-2"}
	assert.NotEqual(t, cache.Namespace(p1), cache.Namespace(p2))

	pShared1 := &auth.Principal{KeyID: "key-1", CacheNamespace: "team-a"}
	pShared2 := &auth.Principal{KeyID: "key-2", CacheNamespace: "team-a"}
	assert.Equal(t, "team-a", cache.Namespace(pShared1))
	assert.Equal(t, cache.Namespace(pShared1), cache.Namespace(pShared2))
}

func TestCacheable(t *testing.T) {
	t.Parallel()

	n1 := 1
	n2 := 2
	t0 := 0.2
	tHigh := 0.8
	maxT := 0.5

	tests := []struct {
		name string
		req  *provider.ChatRequest
		cc   string
		opts cache.Options
		want bool
	}{
		{
			name: "nil request",
			req:  nil,
			want: false,
		},
		{
			name: "basic request",
			req:  &provider.ChatRequest{Model: "m", Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("hi")}}},
			want: true,
		},
		{
			name: "n=1 allowed",
			req:  &provider.ChatRequest{Model: "m", N: &n1},
			want: true,
		},
		{
			name: "n>1 skipped",
			req:  &provider.ChatRequest{Model: "m", N: &n2},
			want: false,
		},
		{
			name: "no-cache header",
			req:  &provider.ChatRequest{Model: "m"},
			cc:   "max-age=0, No-Cache",
			want: false,
		},
		{
			name: "no-store header",
			req:  &provider.ChatRequest{Model: "m"},
			cc:   "no-store",
			want: false,
		},
		{
			name: "temperature within max",
			req:  &provider.ChatRequest{Model: "m", Temperature: &t0},
			opts: cache.Options{MaxTemp: &maxT},
			want: true,
		},
		{
			name: "temperature above max",
			req:  &provider.ChatRequest{Model: "m", Temperature: &tHigh},
			opts: cache.Options{MaxTemp: &maxT},
			want: false,
		},
		{
			name: "image skipped by default",
			req: &provider.ChatRequest{
				Model: "m",
				Messages: []provider.Message{{
					Role:    "user",
					Content: provider.NewPartsContent(provider.ContentPart{Type: "image_url", ImageURL: &provider.ImageURL{URL: "https://example.com/a.png"}}),
				}},
			},
			want: false,
		},
		{
			name: "image allowed when configured",
			req: &provider.ChatRequest{
				Model: "m",
				Messages: []provider.Message{{
					Role:    "user",
					Content: provider.NewPartsContent(provider.ContentPart{Type: "image_url", ImageURL: &provider.ImageURL{URL: "https://example.com/a.png"}}),
				}},
			},
			opts: cache.Options{AllowImages: true},
			want: true,
		},
		{
			name: "tool calls in progress cacheable",
			req: &provider.ChatRequest{
				Model: "m",
				Messages: []provider.Message{
					{Role: "user", Content: provider.NewTextContent("weather?")},
					{Role: "assistant", ToolCalls: []provider.ToolCall{{ID: "c1", Type: "function", Function: provider.FunctionCall{Name: "get_weather"}}}},
					{Role: "tool", ToolCallID: "c1", Content: provider.NewTextContent(`{"temp":20}`)},
				},
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, cache.Cacheable(tc.req, tc.cc, tc.opts))
		})
	}
}

func TestL1FailOpenOnStoreErrors(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := newMemStore()
	store.getErr = errors.New("connection refused")
	store.setErr = errors.New("connection refused")

	l1 := cache.NewL1(store, cache.Options{})
	entry, ok := l1.Get(ctx, "v1:abc")
	assert.False(t, ok)
	assert.Nil(t, entry)

	// Set must not panic or fail.
	l1.Set(ctx, "v1:abc", &cache.Entry{Version: cache.Version, Model: "m"})

	// Corrupt payload in store must fail-open as a miss.
	store.getErr = nil
	store.setErr = nil
	require.NoError(t, store.Set(ctx, "v1:corrupt", []byte("{not-json"), time.Minute))
	entry, ok = l1.Get(ctx, "v1:corrupt")
	assert.False(t, ok)
	assert.Nil(t, entry)
}

func TestL1HitMissStreamNonStreamAndRehydrateE2E(t *testing.T) {
	t.Parallel()

	var upstreamCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		// Upstream must only see redacted placeholder, never raw email.
		assert.NotContains(t, string(body), "alice@example.com")
		assert.NotContains(t, string(body), "bob@example.com")
		assert.Contains(t, string(body), "[REDACTED_EMAIL_1]")

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hello \"},\"finish_reason\":null}]}\n\n")
		_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"[REDACTED_EMAIL_1]!\"},\"finish_reason\":null}]}\n\n")
		_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":4,\"total_tokens\":14}}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	prov := provider.NewOpenAI(provider.OpenAIOptions{
		Name:    "openai",
		BaseURL: srv.URL,
		APIKey:  "sk-test",
	})
	store := newMemStore()
	l1 := cache.NewL1(store, cache.Options{TTL: time.Minute})
	redactor := privacy.NewRedactor(privacy.DefaultDetectors())
	ctx := context.Background()

	// Request 1 (stream, Alice): miss -> upstream -> tee caches placeholder form.
	req1 := &provider.ChatRequest{
		Model:    "public-alias",
		Stream:   true,
		Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("Email alice@example.com")}},
	}
	red1, map1 := redactor.RedactMessages(req1.Messages)
	defer map1.Release()
	req1.Messages = red1
	key1, err := cache.CanonicalKey("tenant-1", "public-alias", req1)
	require.NoError(t, err)

	_, hit := l1.Get(ctx, key1)
	require.False(t, hit)

	upReq1 := *req1
	upReq1.Model = "upstream-model"
	st1, err := prov.ChatStream(ctx, &upReq1)
	require.NoError(t, err)
	tee := cache.NewTeeStream(st1, cache.DefaultMaxBodyBytes, func(e *cache.Entry) {
		l1.Set(ctx, key1, e)
	})
	wrapped1 := privacy.WrapStream(tee, map1)
	var out1 strings.Builder
	for {
		ch, err := wrapped1.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if len(ch.Choices) > 0 {
			out1.WriteString(ch.Choices[0].Delta.Content)
		}
	}
	require.NoError(t, wrapped1.Close())
	assert.Equal(t, "Hello alice@example.com!", out1.String())
	assert.Equal(t, int32(1), upstreamCalls.Load())

	// Request 2 (stream, Bob): identical after redaction -> L1 HIT -> re-hydrated with Bob!
	req2 := &provider.ChatRequest{
		Model:    "public-alias",
		Stream:   true,
		Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("Email bob@example.com")}},
	}
	red2, map2 := redactor.RedactMessages(req2.Messages)
	defer map2.Release()
	req2.Messages = red2
	key2, err := cache.CanonicalKey("tenant-1", "public-alias", req2)
	require.NoError(t, err)
	assert.Equal(t, key1, key2)

	entry2, hit := l1.Get(ctx, key2)
	require.True(t, hit)
	replayed2 := privacy.WrapStream(cache.ReplayStream(ctx, entry2, "public-alias", 0), map2)
	var out2 strings.Builder
	var lastModel string
	for {
		ch, err := replayed2.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		lastModel = ch.Model
		if len(ch.Choices) > 0 {
			out2.WriteString(ch.Choices[0].Delta.Content)
		}
	}
	assert.Equal(t, "Hello bob@example.com!", out2.String())
	assert.Equal(t, "public-alias", lastModel)
	assert.Equal(t, int32(1), upstreamCalls.Load())

	// Request 3 (non-stream, Carol): stream-then-non-stream sharing -> L1 HIT!
	req3 := &provider.ChatRequest{
		Model:    "public-alias",
		Stream:   false,
		Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("Email carol@example.com")}},
	}
	red3, map3 := redactor.RedactMessages(req3.Messages)
	defer map3.Release()
	req3.Messages = red3
	key3, err := cache.CanonicalKey("tenant-1", "public-alias", req3)
	require.NoError(t, err)
	assert.Equal(t, key1, key3)

	entry3, hit := l1.Get(ctx, key3)
	require.True(t, hit)
	resp3 := privacy.RehydrateResponse(cache.ReplayResponse(entry3, "public-alias"), map3)
	require.Len(t, resp3.Choices, 1)
	assert.Equal(t, "Hello carol@example.com!", resp3.Choices[0].Message.Content.Text())
	assert.Equal(t, "public-alias", resp3.Model)
	require.NotNil(t, resp3.Usage)
	assert.Equal(t, 14, resp3.Usage.TotalTokens)
	assert.Equal(t, int32(1), upstreamCalls.Load())
}

type fakeStream struct {
	chunks []provider.Chunk
	pos    int
	errAt  int
	err    error
	usage  *provider.Usage
}

func (f *fakeStream) Recv() (*provider.Chunk, error) {
	if f.err != nil && f.pos == f.errAt {
		return nil, f.err
	}
	if f.pos >= len(f.chunks) {
		return nil, io.EOF
	}
	ch := f.chunks[f.pos]
	f.pos++
	return &ch, nil
}

func (f *fakeStream) Usage() *provider.Usage { return f.usage }
func (f *fakeStream) Close() error           { return nil }

func TestTeeStreamPartialAndOversizeNotCached(t *testing.T) {
	t.Parallel()

	stop := "stop"

	t.Run("mid-stream error", func(t *testing.T) {
		t.Parallel()
		var called bool
		st := &fakeStream{
			chunks: []provider.Chunk{
				{ID: "1", Model: "m", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "hi"}}}},
			},
			errAt: 1,
			err:   errors.New("reset"),
		}
		tee := cache.NewTeeStream(st, 1024, func(_ *cache.Entry) { called = true })
		_, err := tee.Recv()
		require.NoError(t, err)
		_, err = tee.Recv()
		require.Error(t, err)
		assert.False(t, called)
	})

	t.Run("closed before EOF", func(t *testing.T) {
		t.Parallel()
		var called bool
		st := &fakeStream{
			chunks: []provider.Chunk{
				{ID: "1", Model: "m", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "hi"}, FinishReason: &stop}}},
			},
		}
		tee := cache.NewTeeStream(st, 1024, func(_ *cache.Entry) { called = true })
		_, err := tee.Recv()
		require.NoError(t, err)
		require.NoError(t, tee.Close())
		_, err = tee.Recv()
		require.ErrorIs(t, err, io.EOF)
		assert.False(t, called)
	})

	t.Run("missing finish_reason", func(t *testing.T) {
		t.Parallel()
		var called bool
		st := &fakeStream{
			chunks: []provider.Chunk{
				{ID: "1", Model: "m", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "hi"}}}},
			},
		}
		tee := cache.NewTeeStream(st, 1024, func(_ *cache.Entry) { called = true })
		_, err := tee.Recv()
		require.NoError(t, err)
		_, err = tee.Recv()
		require.ErrorIs(t, err, io.EOF)
		assert.False(t, called)
	})

	t.Run("oversize abandoned", func(t *testing.T) {
		t.Parallel()
		var called bool
		st := &fakeStream{
			chunks: []provider.Chunk{
				{ID: "1", Model: "m", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: strings.Repeat("a", 200)}, FinishReason: &stop}}},
			},
		}
		tee := cache.NewTeeStream(st, 100, func(_ *cache.Entry) { called = true })
		_, err := tee.Recv()
		require.NoError(t, err)
		_, err = tee.Recv()
		require.ErrorIs(t, err, io.EOF)
		assert.False(t, called)
	})
}

func TestL1Singleflight(t *testing.T) {
	t.Parallel()

	store := newMemStore()
	l1 := cache.NewL1(store, cache.Options{
		TTL:              time.Minute,
		SingleflightWait: 2 * time.Second,
	})

	var calls atomic.Int32
	gate := make(chan struct{})
	const workers = 10

	var wg sync.WaitGroup
	wg.Add(workers)
	results := make([]*cache.Entry, workers)
	errs := make([]error, workers)

	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			entry, _, err := l1.Do(context.Background(), "v1:sf-key", func(_ context.Context) (*cache.Entry, error) {
				calls.Add(1)
				<-gate
				return &cache.Entry{
					Version: cache.Version,
					Model:   "m",
					Chunks:  []provider.Chunk{{ID: "1", Model: "m"}},
				}, nil
			})
			results[idx] = entry
			errs[idx] = err
		}(i)
	}

	// Give goroutines a moment to enter singleflight, then release leader.
	time.Sleep(30 * time.Millisecond)
	close(gate)
	wg.Wait()

	assert.Equal(t, int32(1), calls.Load())
	for i := range workers {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i])
	}
}

func TestReplayStreamPacingAndCancel(t *testing.T) {
	t.Parallel()

	stop := "stop"
	entry := &cache.Entry{
		Version: cache.Version,
		Model:   "m",
		Chunks: []provider.Chunk{
			{ID: "1", Model: "m", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "a"}}}},
			{ID: "1", Model: "m", Choices: []provider.ChunkChoice{{Delta: provider.Delta{Content: "b"}, FinishReason: &stop}}},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	st := cache.ReplayStream(ctx, entry, "pub-m", 200*time.Millisecond)
	defer func() { _ = st.Close() }()

	ch, err := st.Recv()
	require.NoError(t, err)
	assert.Equal(t, "pub-m", ch.Model)

	cancel()
	_, err = st.Recv()
	require.ErrorIs(t, err, context.Canceled)
}

func FuzzCanonicalKey(f *testing.F) {
	f.Add("ns-1", "gpt-4o", `{"model":"x","messages":[{"role":"user","content":"hi"}],"temperature":0.5,"seed":1}`)
	f.Add("", "m", `{"messages":[],"extra_field":{"b":1,"a":[true,null,1.0]}}`)

	f.Fuzz(func(_ *testing.T, ns, model, raw string) {
		var req provider.ChatRequest
		if err := json.Unmarshal([]byte(raw), &req); err != nil {
			return
		}
		k1, err := cache.CanonicalKey(ns, model, &req)
		if err != nil {
			return
		}
		k2, err := cache.CanonicalKey(ns, model, &req)
		if err != nil || k1 != k2 || !strings.HasPrefix(k1, "v1:") {
			panic("non-deterministic or malformed cache key")
		}
	})
}

func BenchmarkKey(b *testing.B) {
	temp := 0.2
	maxTok := 512
	req := &provider.ChatRequest{
		Model: "gpt-4o",
		Messages: []provider.Message{
			{Role: "system", Content: provider.NewTextContent("You are a helpful assistant.")},
			{Role: "user", Content: provider.NewTextContent("Explain canonical JSON hashing in Go in three bullet points.")},
		},
		Temperature: &temp,
		MaxTokens:   &maxTok,
		Extra: map[string]json.RawMessage{
			"seed": json.RawMessage(`42`),
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := cache.CanonicalKey("tenant-1", "gpt-4o", req); err != nil {
			b.Fatal(err)
		}
	}
}
