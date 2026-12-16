# Tachyon Benchmarks

Deterministic benchmark suite using `benchmarks/fakeupstream` so results never depend on external LLM providers.

## Components

- `benchmarks/fakeupstream/main.go`: stdlib-only fake OpenAI-compatible server (`-latency-ttft`, `-tokens`, `-tps`, `-error-rate`).
- `benchmarks/k6/chat_stream.js` & `chat_nonstream.js`: ramping 10 -> 200 VU scenarios with p95/p99 thresholds and custom `ttft_ms` trend.
- `benchmarks/vegeta/attack.sh` & `steady.sh`: burst (500 concurrent) and steady-rate (500/1000/2000 RPS) non-streaming attacks with latency histograms.
- `benchmarks/overhead.sh`: measures direct `fakeupstream` vs Tachyon p50/p99 latency and RSS (`/proc/<pid>/status` `VmRSS`).
- `benchmarks/compare-litellm.sh`: optional side-by-side comparison when `docker` and `LITELLM_IMAGE` are supplied.
- `benchmarks/micro.sh`: collects `go test -bench=. -benchmem -count=5 ./...` into `benchmarks/micro.txt`.

## Reproduce

1. **Overhead & RSS (`make bench-e2e`)**:
   ```bash
   make bench-e2e
   ```
   Generates `benchmarks/RESULTS.md` with `lscpu`/`free -h` machine specs and measured output.

2. **Microbenchmarks**:
   ```bash
   ./benchmarks/micro.sh
   # Optional: go install golang.org/x/perf/cmd/benchstat@latest && benchstat benchmarks/micro.txt
   ```

3. **k6 Ramping Scenarios**:
   ```bash
   k6 run -e TARGET_URL=http://127.0.0.1:8080 -e TACHYON_KEY=tch-live-... benchmarks/k6/chat_stream.js
   k6 run -e TARGET_URL=http://127.0.0.1:8080 -e TACHYON_KEY=tch-live-... benchmarks/k6/chat_nonstream.js
   ```

4. **Vegeta Steady-Rate & Burst**:
   ```bash
   TACHYON_KEY=tch-live-... TARGET_URL=http://127.0.0.1:8080 ./benchmarks/vegeta/steady.sh
   TACHYON_KEY=tch-live-... TARGET_URL=http://127.0.0.1:8080 ./benchmarks/vegeta/attack.sh
   ```

## Honest Methodology

- Always run a warmup pass before recording numbers (CPU frequency scaling, connection pools, Go heap growth).
- Repeat each benchmark 5 times (`-count=5` for Go microbenchmarks) and report the median rather than cherry-picking best runs.
- Loopback benchmarks measure gateway overhead without WAN jitter; real-world TTFT is dominated by upstream inference latency.
- Always record `lscpu` and `free -h` alongside results in `benchmarks/RESULTS.md`.
