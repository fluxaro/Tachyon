package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	targetURL := fs.String("url", "http://127.0.0.1:8080", "base URL of Tachyon gateway")
	apiKey := fs.String("key", "", "virtual API key (Bearer token)")
	model := fs.String("model", "gpt-4o", "model alias to request")
	concurrency := fs.Int("c", 50, "concurrent workers")
	total := fs.Int("n", 2000, "total requests")
	streaming := fs.Bool("stream", false, "send streaming requests and measure TTFT")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *concurrency <= 0 || *total <= 0 {
		return fmt.Errorf("-c and -n must be > 0")
	}

	endpoint := strings.TrimRight(*targetURL, "/") + "/v1/chat/completions"
	payload, err := json.Marshal(map[string]any{
		"model":    *model,
		"stream":   *streaming,
		"messages": []map[string]string{{"role": "user", "content": "ping"}},
	})
	if err != nil {
		return err
	}

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        *concurrency * 2,
			MaxIdleConnsPerHost: *concurrency * 2,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	var idx atomic.Int64
	var okCount atomic.Int64
	var errCount atomic.Int64

	durs := make([]time.Duration, *total)
	ttfts := make([]time.Duration, *total)

	startAll := time.Now()
	var wg sync.WaitGroup
	wg.Add(*concurrency)
	for range *concurrency {
		go func() {
			defer wg.Done()
			for {
				i := int(idx.Add(1) - 1)
				if i >= *total {
					return
				}
				dur, ttft, reqErr := sendBenchReq(context.Background(), client, endpoint, *apiKey, payload, *streaming)
				if reqErr != nil {
					errCount.Add(1)
					continue
				}
				okCount.Add(1)
				durs[i] = dur
				ttfts[i] = ttft
			}
		}()
	}
	wg.Wait()
	wall := time.Since(startAll)

	validDurs := make([]time.Duration, 0, okCount.Load())
	validTTFTs := make([]time.Duration, 0, okCount.Load())
	for i := range *total {
		if durs[i] > 0 {
			validDurs = append(validDurs, durs[i])
		}
		if ttfts[i] > 0 {
			validTTFTs = append(validTTFTs, ttfts[i])
		}
	}
	sort.Slice(validDurs, func(i, j int) bool { return validDurs[i] < validDurs[j] })
	sort.Slice(validTTFTs, func(i, j int) bool { return validTTFTs[i] < validTTFTs[j] })

	rps := float64(okCount.Load()) / wall.Seconds()
	_, _ = fmt.Fprintf(os.Stdout, "Requests: %d ok, %d err in %v (%.1f req/s)\n", okCount.Load(), errCount.Load(), wall.Round(time.Millisecond), rps)
	if len(validDurs) > 0 {
		_, _ = fmt.Fprintf(os.Stdout, "Duration: p50=%v p95=%v p99=%v\n",
			percentile(validDurs, 0.50), percentile(validDurs, 0.95), percentile(validDurs, 0.99))
	}
	if *streaming && len(validTTFTs) > 0 {
		_, _ = fmt.Fprintf(os.Stdout, "TTFT:     p50=%v p95=%v p99=%v\n",
			percentile(validTTFTs, 0.50), percentile(validTTFTs, 0.95), percentile(validTTFTs, 0.99))
	}
	return nil
}

func sendBenchReq(ctx context.Context, client *http.Client, endpoint, apiKey string, payload []byte, streaming bool) (time.Duration, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return 0, 0, fmt.Errorf("status %d", resp.StatusCode)
	}

	if !streaming {
		_, _ = io.Copy(io.Discard, resp.Body)
		return time.Since(start), 0, nil
	}

	var ttft time.Duration
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Bytes()
		if ttft == 0 && bytes.HasPrefix(line, []byte("data:")) && !bytes.Contains(line, []byte("[DONE]")) {
			ttft = time.Since(start)
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, 0, err
	}
	return time.Since(start), ttft, nil
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * q)
	return sorted[idx]
}
