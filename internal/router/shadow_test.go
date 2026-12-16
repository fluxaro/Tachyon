package router

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type mockShadowProvider struct {
	name    string
	delay   time.Duration
	err     error
	calls   atomic.Int32
	mu      sync.Mutex
	lastReq *provider.ChatRequest
}

func (m *mockShadowProvider) Name() string { return m.name }
func (m *mockShadowProvider) Chat(ctx context.Context, req *provider.ChatRequest) (*provider.ChatResponse, error) {
	m.calls.Add(1)
	m.mu.Lock()
	cp := *req
	m.lastReq = &cp
	m.mu.Unlock()

	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.err != nil {
		return nil, m.err
	}
	return &provider.ChatResponse{
		Model:   req.Model,
		Choices: []provider.Choice{{Index: 0, Message: provider.Message{Role: "assistant", Content: provider.NewTextContent("shadow-ok")}}},
		Usage:   &provider.Usage{PromptTokens: 10, CompletionTokens: 2, TotalTokens: 12},
	}, nil
}
func (m *mockShadowProvider) ChatStream(context.Context, *provider.ChatRequest) (provider.Stream, error) {
	return nil, nil
}
func (m *mockShadowProvider) Embed(context.Context, *provider.EmbedRequest) (*provider.EmbedResponse, error) {
	return nil, nil
}

func TestShadowSamplingSemaphoreNoPIIAndNonBlocking(t *testing.T) {
	t.Parallel()

	// 1. Sampling distribution with deterministic Rand.
	var sampled atomic.Int32
	mp := &mockShadowProvider{name: "shadow-1"}
	sr := NewShadowRunner(ShadowOptions{
		MaxConcurrent: 1000,
		Rand:          rand.New(rand.NewPCG(7, 9)), //nolint:gosec // deterministic test PRNG
		OnResult:      func(ShadowResult) { sampled.Add(1) },
	})

	req := &provider.ChatRequest{Model: "gpt-4o", Messages: []provider.Message{{Role: "user", Content: provider.NewTextContent("hi")}}}
	for range 1000 {
		sr.MaybeFire(ShadowParams{
			RequestID: "r",
			Target:    ShadowTarget{Provider: mp, UpstreamModel: "m", Percent: 25},
			Req:       req,
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sr.Close(ctx)
	got := sampled.Load()
	if got < 200 || got > 300 {
		t.Fatalf("sampled = %d/1000, expected ~250", got)
	}

	// 2. Non-blocking when shadow hangs 5s + semaphore saturation skips + error ignored.
	hangProv := &mockShadowProvider{name: "hang", delay: 5 * time.Second}
	srSat := NewShadowRunner(ShadowOptions{MaxConcurrent: 2})
	start := time.Now()
	for range 5 {
		srSat.MaybeFire(ShadowParams{
			Target: ShadowTarget{Provider: hangProv, UpstreamModel: "m", Percent: 100},
			Req:    req,
		})
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatalf("MaybeFire blocked caller")
	}
	if srSat.Skipped() != 3 {
		t.Fatalf("Skipped = %d, want 3", srSat.Skipped())
	}
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer shortCancel()
	srSat.Close(shortCtx)

	// 3. No PII in shadow request & skip tools / no_shadow.
	red := privacy.NewRedactor(nil)
	redMsgs, m := red.RedactMessages([]provider.Message{{Role: "user", Content: provider.NewTextContent("secret alice@example.com")}})
	defer m.Release()

	piiProv := &mockShadowProvider{name: "pii", err: errors.New("shadow failed")}
	var gotErrResult atomic.Bool
	srPII := NewShadowRunner(ShadowOptions{
		OnResult: func(res ShadowResult) {
			if res.Error != "" {
				gotErrResult.Store(true)
			}
		},
	})
	srPII.MaybeFire(ShadowParams{
		Target: ShadowTarget{Provider: piiProv, UpstreamModel: "m", Percent: 100},
		Req:    &provider.ChatRequest{Model: "gpt-4o", Messages: redMsgs},
	})
	srPII.MaybeFire(ShadowParams{
		Target:   ShadowTarget{Provider: piiProv, UpstreamModel: "m", Percent: 100},
		Req:      &provider.ChatRequest{Model: "gpt-4o", Messages: redMsgs},
		NoShadow: true,
	})
	srPII.Close(ctx)

	if piiProv.calls.Load() != 1 || !gotErrResult.Load() {
		t.Fatalf("calls=%d gotErr=%v, want 1/true", piiProv.calls.Load(), gotErrResult.Load())
	}
	if strings.Contains(piiProv.lastReq.Messages[0].Content.Text(), "alice@example.com") {
		t.Fatalf("shadow request leaked raw PII")
	}
}
