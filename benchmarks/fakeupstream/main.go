// Command fakeupstream is a deterministic, stdlib-only OpenAI-compatible
// upstream server used by Tachyon benchmarks.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync/atomic"
	"time"
)

type chatReq struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

func main() {
	listen := flag.String("listen", ":19000", "listen address")
	ttft := flag.Duration("latency-ttft", 50*time.Millisecond, "simulated time to first token")
	tokens := flag.Int("tokens", 200, "tokens per response")
	tps := flag.Float64("tps", 100, "token emission rate (tokens/sec)")
	errorRate := flag.Float64("error-rate", 0.0, "deterministic error fraction in [0,1]")
	flag.Parse()

	var reqCounter atomic.Uint64

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})

	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		n := reqCounter.Add(1)
		if *errorRate > 0 {
			// Deterministic modulo-1000 error injection.
			threshold := uint64(*errorRate * 1000)
			if (n % 1000) < threshold {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `{"error":{"message":"simulated upstream 500","type":"server_error"}}`)
				return
			}
		}

		var req chatReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Model == "" {
			req.Model = "gpt-4o"
		}

		if *ttft > 0 {
			timer := time.NewTimer(*ttft)
			select {
			case <-timer.C:
			case <-r.Context().Done():
				timer.Stop()
				return
			}
		}

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w,
				`{"id":"chatcmpl-bench-%d","object":"chat.completion","created":1700000000,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":%d,"total_tokens":%d}}`,
				n, req.Model, *tokens, 10+*tokens,
			)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		fl, _ := w.(http.Flusher)

		var tokenInterval time.Duration
		if *tps > 0 {
			tokenInterval = time.Duration(float64(time.Second) / *tps)
		}

		for i := range *tokens {
			if r.Context().Err() != nil {
				return
			}
			roleField := ""
			if i == 0 {
				roleField = `"role":"assistant",`
			}
			_, _ = fmt.Fprintf(w,
				"data: {\"id\":\"chatcmpl-bench-%d\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{%s\"content\":\"tok \"},\"finish_reason\":null}]}\n\n",
				n, req.Model, roleField,
			)
			if fl != nil {
				fl.Flush()
			}
			if tokenInterval > 0 && i+1 < *tokens {
				t := time.NewTimer(tokenInterval)
				select {
				case <-t.C:
				case <-r.Context().Done():
					t.Stop()
					return
				}
			}
		}

		_, _ = fmt.Fprintf(w,
			"data: {\"id\":\"chatcmpl-bench-%d\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":%d,\"total_tokens\":%d}}\n\n",
			n, req.Model, *tokens, 10+*tokens,
		)
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if fl != nil {
			fl.Flush()
		}
	})

	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("fakeupstream listening on %s (ttft=%v tokens=%d tps=%.1f error_rate=%.3f)", *listen, *ttft, *tokens, *tps, *errorRate)
	log.Fatal(srv.ListenAndServe())
}
