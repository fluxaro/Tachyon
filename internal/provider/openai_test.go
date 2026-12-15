package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestOpenAIChatAndEmbedSuccess(t *testing.T) {
	t.Parallel()

	var gotAuth, gotUA, gotCustom string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotUA = r.Header.Get("User-Agent")
		gotCustom = r.Header.Get("X-Custom")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/chat/completions":
			_, _ = w.Write([]byte(`{
				"id":"chatcmpl-1",
				"object":"chat.completion",
				"created":1700000000,
				"model":"gpt-4o",
				"choices":[{"index":0,"message":{"role":"assistant","content":"hi!"},"finish_reason":"stop"}],
				"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}
			}`))
		case "/embeddings":
			_, _ = w.Write([]byte(`{
				"object":"list",
				"data":[{"index":0,"embedding":[0.1,0.2]}],
				"usage":{"prompt_tokens":2,"total_tokens":2}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := NewOpenAI(OpenAIOptions{
		Name:    "openai-test",
		BaseURL: srv.URL,
		APIKey:  "sk-test-secret",
		Headers: map[string]string{"X-Custom": "val"},
		Version: "1.2.3",
	})
	defer p.client.CloseIdleConnections()

	resp, err := p.Chat(context.Background(), &ChatRequest{
		Model:    "gpt-4o",
		Messages: []Message{{Role: "user", Content: NewTextContent("hello")}},
	})
	if err != nil {
		t.Fatalf("Chat failed: %v", err)
	}
	if gotAuth != "Bearer sk-test-secret" {
		t.Errorf("Authorization = %q, want Bearer sk-test-secret", gotAuth)
	}
	if gotUA != "tachyon/1.2.3" {
		t.Errorf("User-Agent = %q, want tachyon/1.2.3", gotUA)
	}
	if gotCustom != "val" {
		t.Errorf("X-Custom = %q, want val", gotCustom)
	}
	if len(resp.Choices) != 1 || resp.Choices[0].Message.Content.Text() != "hi!" {
		t.Fatalf("unexpected ChatResponse: %+v", resp)
	}

	emb, err := p.Embed(context.Background(), &EmbedRequest{
		Model: "text-embedding-3-small",
		Input: []string{"hello"},
	})
	if err != nil {
		t.Fatalf("Embed failed: %v", err)
	}
	if len(emb.Data) != 1 || len(emb.Data[0].Embedding) != 2 {
		t.Fatalf("unexpected EmbedResponse: %+v", emb)
	}
}

func TestOpenAIChatStreamSuccessAndGoldenRequest(t *testing.T) {
	t.Parallel()

	var capturedBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		events := []string{
			": keepalive\n\n",
			"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n",
			"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hel\"},\"finish_reason\":null}]}\n\n",
			"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}]}\n\n",
			"data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2,\"total_tokens\":6}}\n\n",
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

	p := NewOpenAI(OpenAIOptions{
		Name:              "openai-stream",
		BaseURL:           srv.URL,
		APIKey:            "sk-1",
		ForceIncludeUsage: true,
	})
	defer p.client.CloseIdleConnections()

	st, err := p.ChatStream(context.Background(), &ChatRequest{
		Model:       "gpt-4o",
		Messages:    []Message{{Role: "user", Content: NewTextContent("hello")}},
		Temperature: floatPtr(0.5),
	})
	if err != nil {
		t.Fatalf("ChatStream failed: %v", err)
	}
	defer func() {
		_ = st.Close()
		_ = st.Close() // idempotent
	}()

	var text strings.Builder
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv failed: %v", err)
		}
		if len(ch.Choices) > 0 {
			text.WriteString(ch.Choices[0].Delta.Content)
		}
	}
	if text.String() != "hello" {
		t.Fatalf("streamed text = %q, want hello", text.String())
	}
	usage := st.Usage()
	if usage == nil || usage.TotalTokens != 6 {
		t.Fatalf("usage = %+v, want TotalTokens=6", usage)
	}

	// Golden request body comparison.
	goldenBytes, err := os.ReadFile(filepath.Join("testdata", "openai_chat_request.golden.json"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(capturedBody, &gotMap); err != nil {
		t.Fatalf("unmarshal captured: %v", err)
	}
	if err := json.Unmarshal(goldenBytes, &wantMap); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	if !reflect.DeepEqual(gotMap, wantMap) {
		t.Fatalf("request body mismatch:\ngot:  %s\nwant: %s", capturedBody, goldenBytes)
	}
}

func TestOpenAIErrorStatuses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		status         int
		retryAfterHdr  string
		body           string
		wantRetryable  bool
		wantRetryAfter time.Duration
		wantMsgSubstr  string
	}{
		{
			name:           "429 with Retry-After",
			status:         http.StatusTooManyRequests,
			retryAfterHdr:  "12",
			body:           `{"error":{"message":"rate limit exceeded","type":"rate_limit_error"}}`,
			wantRetryable:  true,
			wantRetryAfter: 12 * time.Second,
			wantMsgSubstr:  "rate limit exceeded",
		},
		{
			name:          "500 internal server error",
			status:        http.StatusInternalServerError,
			body:          `upstream exploded`,
			wantRetryable: true,
			wantMsgSubstr: "upstream exploded",
		},
		{
			name:          "400 bad request",
			status:        http.StatusBadRequest,
			body:          `{"error":{"message":"invalid model"}}`,
			wantRetryable: false,
			wantMsgSubstr: "invalid model",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.retryAfterHdr != "" {
					w.Header().Set("Retry-After", tc.retryAfterHdr)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			p := NewOpenAI(OpenAIOptions{Name: "test", BaseURL: srv.URL})
			defer p.client.CloseIdleConnections()

			_, err := p.Chat(context.Background(), &ChatRequest{
				Model:    "gpt-4o",
				Messages: []Message{{Role: "user", Content: NewTextContent("hi")}},
			})
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			var pe *ProviderError
			if !errors.As(err, &pe) {
				t.Fatalf("expected *ProviderError, got %T", err)
			}
			if pe.Status != tc.status {
				t.Errorf("Status = %d, want %d", pe.Status, tc.status)
			}
			if pe.Retryable != tc.wantRetryable {
				t.Errorf("Retryable = %v, want %v", pe.Retryable, tc.wantRetryable)
			}
			if pe.RetryAfter != tc.wantRetryAfter {
				t.Errorf("RetryAfter = %v, want %v", pe.RetryAfter, tc.wantRetryAfter)
			}
			if !strings.Contains(pe.Error(), tc.wantMsgSubstr) {
				t.Errorf("Error() = %q, want substring %q", pe.Error(), tc.wantMsgSubstr)
			}
		})
	}
}

func TestOpenAIStreamMalformedChunk(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {not-valid-json}\n\n")
	}))
	defer srv.Close()

	p := NewOpenAI(OpenAIOptions{Name: "test", BaseURL: srv.URL})
	defer p.client.CloseIdleConnections()

	st, err := p.ChatStream(context.Background(), &ChatRequest{Model: "gpt-4o"})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	defer func() { _ = st.Close() }()

	_, err = st.Recv()
	if err == nil {
		t.Fatalf("expected error on malformed JSON chunk")
	}
	if !IsRetryable(err) {
		t.Fatalf("expected malformed first chunk to be retryable")
	}
}

func TestOpenAIStreamTTFTTimeout(t *testing.T) {
	t.Parallel()

	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-block
	}))
	defer func() {
		close(block)
		srv.Close()
	}()

	p := NewOpenAI(OpenAIOptions{
		Name:        "test-ttft",
		BaseURL:     srv.URL,
		TTFTTimeout: 80 * time.Millisecond,
	})
	defer p.client.CloseIdleConnections()

	st, err := p.ChatStream(context.Background(), &ChatRequest{Model: "gpt-4o"})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	defer func() { _ = st.Close() }()

	_, err = st.Recv()
	if !errors.Is(err, ErrTTFTTimeout) {
		t.Fatalf("err = %v, want ErrTTFTTimeout", err)
	}
	if !IsRetryable(err) {
		t.Fatalf("expected TTFT timeout to be retryable")
	}
}

func TestOpenAIStreamMidStreamDrop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		sendFirst     bool
		wantRetryable bool
	}{
		{name: "drop before first chunk is retryable", sendFirst: false, wantRetryable: true},
		{name: "drop after first chunk is not retryable", sendFirst: true, wantRetryable: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Fatal("hijacker not supported")
				}
				conn, buf, err := hj.Hijack()
				if err != nil {
					t.Fatal(err)
				}
				_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
				if tc.sendFirst {
					chunk := "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"
					_, _ = fmt.Fprintf(buf, "%x\r\n%s\r\n", len(chunk), chunk)
				} else {
					partial := "data: {\"id\":\"1\""
					_, _ = fmt.Fprintf(buf, "%x\r\n%s\r\n", len(partial), partial)
				}
				_ = buf.Flush()
				_ = conn.(*net.TCPConn).SetLinger(0)
				_ = conn.Close()
			}))
			defer srv.Close()

			p := NewOpenAI(OpenAIOptions{Name: "drop", BaseURL: srv.URL})
			defer p.client.CloseIdleConnections()

			st, err := p.ChatStream(context.Background(), &ChatRequest{Model: "gpt-4o"})
			if err != nil {
				t.Fatalf("ChatStream: %v", err)
			}
			defer func() { _ = st.Close() }()

			if tc.sendFirst {
				ch, err := st.Recv()
				if err != nil {
					t.Fatalf("first Recv: %v", err)
				}
				if ch.Choices[0].Delta.Content != "hi" {
					t.Fatalf("got %q, want hi", ch.Choices[0].Delta.Content)
				}
			}

			_, err = st.Recv()
			if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("expected non-EOF error on mid-stream drop, got %v", err)
			}
			if IsRetryable(err) != tc.wantRetryable {
				t.Fatalf("IsRetryable = %v, want %v (err=%v)", IsRetryable(err), tc.wantRetryable, err)
			}
		})
	}
}

func TestOpenAIStreamContextCancel(t *testing.T) {
	t.Parallel()

	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"}}]}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-block
	}))
	defer func() {
		close(block)
		srv.Close()
	}()

	p := NewOpenAI(OpenAIOptions{Name: "cancel", BaseURL: srv.URL})
	defer p.client.CloseIdleConnections()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := p.ChatStream(ctx, &ChatRequest{Model: "gpt-4o"})
	if err != nil {
		t.Fatalf("ChatStream: %v", err)
	}
	defer func() { _ = st.Close() }()

	if _, err := st.Recv(); err != nil {
		t.Fatalf("first Recv: %v", err)
	}

	cancel()
	_, err = st.Recv()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
