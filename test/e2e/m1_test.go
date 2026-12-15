//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/gateway"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/stream"
)

func startTestTachyon(t *testing.T, upstreamURL string) (addr string, shutdown func()) {
	t.Helper()

	cfg := &config.Config{
		Server: config.ServerConfig{
			Listen:            "127.0.0.1:0",
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       30 * time.Second,
			MaxBodyBytes:      1 << 20,
			ShutdownTimeout:   5 * time.Second,
		},
		Providers: []config.ProviderConfig{
			{
				Name:         "fake-openai",
				Type:         "openai",
				BaseURL:      upstreamURL,
				APIKey:       "sk-e2e-test",
				Timeout:      10 * time.Second,
				TTFTTimeout:  5 * time.Second,
				MaxIdleConns: 32,
			},
		},
		Models: []config.ModelConfig{
			{
				Name:     "gpt-4o",
				Strategy: "weighted",
				Targets: []config.TargetConfig{
					{Provider: "fake-openai", UpstreamModel: "gpt-4o-upstream", Weight: 100},
				},
			},
		},
	}

	providers, err := gateway.BuildProviders(cfg.Providers, "e2e")
	if err != nil {
		t.Fatalf("BuildProviders: %v", err)
	}
	tbl, err := router.BuildTable(cfg, providers)
	if err != nil {
		t.Fatalf("BuildTable: %v", err)
	}
	r := router.New(tbl)

	srv := gateway.NewServer(gateway.Deps{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Router: gateway.NewRouterAdapter(r),
		Models: r.Models(),
	}, cfg.Server)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if a := srv.Addr(); a != "" {
			return a, func() {
				cancel()
				if err := <-errCh; err != nil {
					t.Errorf("server Run returned error: %v", err)
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	t.Fatal("server did not bind in time")
	return "", nil
}

func TestE2EStreamAndNonStream(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req provider.ChatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"`+req.Model+`","choices":[{"index":0,"message":{"role":"assistant","content":"pong"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}`)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		events := []string{
			"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o-upstream\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"},\"finish_reason\":null}]}\n\n",
			"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o-upstream\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"!\"},\"finish_reason\":\"stop\"}]}\n\n",
			"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o-upstream\",\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n",
			"data: [DONE]\n\n",
		}
		for _, ev := range events {
			_, _ = io.WriteString(w, ev)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer upstream.Close()

	addr, stop := startTestTachyon(t, upstream.URL)
	defer stop()

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. /v1/models
	resp, err := client.Get("http://" + addr + "/v1/models")
	if err != nil {
		t.Fatalf("GET /v1/models: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/v1/models status = %d, want 200", resp.StatusCode)
	}

	// 2. Non-stream
	nonStreamBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"ping"}]}`
	resp, err = client.Post("http://"+addr+"/v1/chat/completions", "application/json", strings.NewReader(nonStreamBody))
	if err != nil {
		t.Fatalf("POST non-stream: %v", err)
	}
	var chatResp provider.ChatResponse
	err = json.NewDecoder(resp.Body).Decode(&chatResp)
	_ = resp.Body.Close()
	if err != nil || chatResp.Model != "gpt-4o" || chatResp.Choices[0].Message.Content.Text() != "pong" {
		t.Fatalf("unexpected non-stream response: err=%v resp=%+v", err, chatResp)
	}

	// 3. Stream with include_usage=true
	streamBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`
	resp, err = client.Post("http://"+addr+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatalf("POST stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	sr := stream.NewReader(resp.Body, stream.ReaderOptions{})
	defer func() { _ = sr.Close() }()

	var gotDone bool
	var gotUsage *provider.Usage
	var text strings.Builder
	for {
		ev, err := sr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("stream Next: %v", err)
		}
		if ev.IsDone() {
			gotDone = true
			continue
		}
		var ch provider.Chunk
		if err := json.Unmarshal(ev.Data, &ch); err != nil {
			t.Fatalf("invalid chunk JSON %s: %v", ev.Data, err)
		}
		if ch.Model != "gpt-4o" {
			t.Fatalf("chunk model = %q, want gpt-4o", ch.Model)
		}
		for _, c := range ch.Choices {
			text.WriteString(c.Delta.Content)
		}
		if ch.Usage != nil {
			gotUsage = ch.Usage
		}
	}
	if !gotDone || text.String() != "hello!" || gotUsage == nil || gotUsage.TotalTokens != 5 {
		t.Fatalf("stream mismatch: done=%v text=%q usage=%+v", gotDone, text.String(), gotUsage)
	}
}

func TestE2EAddedLatencyOverhead(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o-upstream","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer upstream.Close()

	addr, stop := startTestTachyon(t, upstream.URL)
	defer stop()

	const n = 2000
	payload := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	client := &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 10},
		Timeout:   5 * time.Second,
	}
	defer client.CloseIdleConnections()

	measure := func(url string) []time.Duration {
		// Warmup.
		for range 50 {
			r, err := client.Post(url, "application/json", bytes.NewReader(payload))
			if err != nil {
				t.Fatalf("warmup %s: %v", url, err)
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
		durs := make([]time.Duration, n)
		for i := range n {
			start := time.Now()
			r, err := client.Post(url, "application/json", bytes.NewReader(payload))
			if err != nil {
				t.Fatalf("request %d %s: %v", i, url, err)
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			durs[i] = time.Since(start)
		}
		slices.Sort(durs)
		return durs
	}

	direct := measure(upstream.URL + "/chat/completions")
	proxied := measure("http://" + addr + "/v1/chat/completions")

	p50Added := proxied[n/2] - direct[n/2]
	p99Added := proxied[int(float64(n)*0.99)] - direct[int(float64(n)*0.99)]
	t.Logf("E2E overhead (%d reqs): p50 added=%v, p99 added=%v (direct p99=%v, proxied p99=%v)",
		n, p50Added, p99Added, direct[int(float64(n)*0.99)], proxied[int(float64(n)*0.99)])

	if p99Added >= 5*time.Millisecond {
		if os.Getenv("TACHYON_STRICT_PERF") == "1" {
			t.Fatalf("p99 added overhead %v >= 5ms", p99Added)
		}
		t.Logf("WARNING: p99 added overhead %v >= 5ms", p99Added)
	}
}
