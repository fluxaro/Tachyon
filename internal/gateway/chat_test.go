package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
)

type testRouter struct {
	targets map[string]Target
}

func (r *testRouter) Plan(model string) ([]Target, error) {
	t, ok := r.targets[model]
	if !ok {
		return nil, errors.New("unknown model")
	}
	return []Target{t}, nil
}

func newTestGateway(t *testing.T, upstreamURL string, models []string, targets map[string]Target) *Server {
	t.Helper()
	_ = upstreamURL
	fixed := time.Unix(1700000000, 0)
	return NewServer(Deps{
		Logger: discardLogger(),
		Clock:  func() time.Time { return fixed },
		Router: &testRouter{targets: targets},
		Models: models,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})
}

func TestModelsEndpoint(t *testing.T) {
	t.Parallel()

	s := newTestGateway(t, "", []string{"gpt-4o", "claude-3"}, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/models", nil)
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var got modelListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Object != "list" || len(got.Data) != 2 {
		t.Fatalf("unexpected /v1/models: %+v", got)
	}
	if got.Data[0].ID != "gpt-4o" || got.Data[0].Object != "model" || got.Data[0].OwnedBy != "tachyon" || got.Data[0].Created != 1700000000 {
		t.Fatalf("unexpected first model entry: %+v", got.Data[0])
	}
}

func TestChatNonStreamAndAliasRewriting(t *testing.T) {
	t.Parallel()

	var upstreamModel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req provider.ChatRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		upstreamModel = req.Model
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o-2024-08-06","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
	}))
	defer srv.Close()

	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "openai", BaseURL: srv.URL, APIKey: "sk-test"})
	s := newTestGateway(t, srv.URL, []string{"smart"}, map[string]Target{
		"smart": {Provider: p, UpstreamModel: "gpt-4o-2024-08-06"},
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{
		"model":"smart",
		"messages":[{"role":"user","content":"hello"}]
	}`))
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if upstreamModel != "gpt-4o-2024-08-06" {
		t.Fatalf("upstream model = %q, want gpt-4o-2024-08-06", upstreamModel)
	}
	var resp provider.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Model != "smart" {
		t.Fatalf("response model = %q, want smart", resp.Model)
	}
}

func TestChatStreamUsageVisibilityAndSSEFormat(t *testing.T) {
	t.Parallel()

	for _, clientWantsUsage := range []bool{false, true} {
		t.Run(fmt.Sprintf("include_usage_%v", clientWantsUsage), func(t *testing.T) {
			t.Parallel()

			var upstreamSawIncludeUsage bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req provider.ChatRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				upstreamSawIncludeUsage = req.StreamOptions != nil && req.StreamOptions.IncludeUsage

				w.Header().Set("Content-Type", "text/event-stream")
				flusher, _ := w.(http.Flusher)
				events := []string{
					"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"upstream-m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"},\"finish_reason\":null}]}\n\n",
					"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"upstream-m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":1,\"total_tokens\":6}}\n\n",
					"data: [DONE]\n\n",
				}
				for _, ev := range events {
					_, _ = io.WriteString(w, ev)
					if flusher != nil {
						flusher.Flush()
					}
				}
			}))
			defer srv.Close()

			p := provider.NewOpenAI(provider.OpenAIOptions{Name: "openai", BaseURL: srv.URL, ForceIncludeUsage: true})
			s := newTestGateway(t, srv.URL, []string{"alias-m"}, map[string]Target{
				"alias-m": {Provider: p, UpstreamModel: "upstream-m"},
			})

			body := `{"model":"alias-m","messages":[{"role":"user","content":"hi"}],"stream":true}`
			if clientWantsUsage {
				body = `{"model":"alias-m","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			s.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			if !upstreamSawIncludeUsage {
				t.Fatalf("upstream did not receive stream_options.include_usage=true")
			}
			if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
				t.Fatalf("Content-Type = %q, want text/event-stream", ct)
			}

			out := rec.Body.String()
			if strings.Contains(out, "upstream-m") || !strings.Contains(out, `"model":"alias-m"`) {
				t.Fatalf("model alias not rewritten in SSE output: %s", out)
			}
			if !strings.HasSuffix(out, "data: [DONE]\n\n") {
				t.Fatalf("SSE output missing [DONE]: %s", out)
			}
			hasUsage := strings.Contains(out, `"usage"`)
			if hasUsage != clientWantsUsage {
				t.Fatalf("hasUsage = %v, want %v; body:\n%s", hasUsage, clientWantsUsage, out)
			}
		})
	}
}

func TestChatErrorsBeforeAndAfterFirstByte(t *testing.T) {
	t.Parallel()

	// 1. Validation & unknown model.
	sEmpty := newTestGateway(t, "", nil, nil)
	for _, tc := range []struct {
		body     string
		wantCode int
	}{
		{`{"model":"","messages":[{"role":"user","content":"hi"}]}`, http.StatusBadRequest},
		{`{"model":"gpt-4o","messages":[]}`, http.StatusBadRequest},
		{`{"model":"unknown","messages":[{"role":"user","content":"hi"}]}`, http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(tc.body))
		sEmpty.Handler().ServeHTTP(rec, req)
		if rec.Code != tc.wantCode {
			t.Fatalf("body %s -> status %d, want %d", tc.body, rec.Code, tc.wantCode)
		}
	}

	// 2. Error before first byte -> JSON error (NOT SSE).
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `boom`)
	}))
	defer errSrv.Close()

	pErr := provider.NewOpenAI(provider.OpenAIOptions{Name: "err", BaseURL: errSrv.URL})
	sErr := newTestGateway(t, errSrv.URL, []string{"m"}, map[string]Target{
		"m": {Provider: pErr, UpstreamModel: "m"},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	sErr.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("pre-first-byte status = %d, want 502", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("pre-first-byte Content-Type = %q, want application/json", ct)
	}

	// 3. Error after first byte -> SSE error event + [DONE].
	dropSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj := w.(http.Hijacker)
		conn, buf, _ := hj.Hijack()
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		chunk := "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"
		_, _ = fmt.Fprintf(buf, "%x\r\n%s\r\n", len(chunk), chunk)
		_ = buf.Flush()
		_ = conn.(*net.TCPConn).SetLinger(0)
		_ = conn.Close()
	}))
	defer dropSrv.Close()

	pDrop := provider.NewOpenAI(provider.OpenAIOptions{Name: "drop", BaseURL: dropSrv.URL})
	sDrop := newTestGateway(t, dropSrv.URL, []string{"m"}, map[string]Target{
		"m": {Provider: pDrop, UpstreamModel: "m"},
	})
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	sDrop.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("post-first-byte status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"error"`) || !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("expected SSE error event + [DONE], got:\n%s", body)
	}
}

func TestChatStreamClientDisconnectCancelsUpstream(t *testing.T) {
	t.Parallel()

	upstreamCanceled := make(chan struct{})
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
		close(upstreamCanceled)
	}))
	defer upstreamSrv.Close()

	p := provider.NewOpenAI(provider.OpenAIOptions{Name: "slow", BaseURL: upstreamSrv.URL})
	gw := newTestGateway(t, upstreamSrv.URL, []string{"m"}, map[string]Target{
		"m": {Provider: p, UpstreamModel: "m"},
	})

	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	br := bufio.NewReader(resp.Body)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatalf("read first line: %v", err)
	}
	cancel()
	_ = resp.Body.Close()

	select {
	case <-upstreamCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream handler did not observe context cancellation")
	}
}
