#!/usr/bin/env bash
set -euo pipefail

# Measures added p50/p99 latency overhead and RSS of Tachyon vs direct fakeupstream.
# Writes machine specs and measured results to benchmarks/RESULTS.md when WRITE_RESULTS=1.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CONCURRENCY="${CONCURRENCY:-50}"
REQUESTS="${REQUESTS:-2000}"
WRITE_RESULTS="${WRITE_RESULTS:-0}"

TMP_DIR="$(mktemp -d)"
UP_PID=""
TACH_PID=""
cleanup() {
  [[ -n "$TACH_PID" ]] && kill "$TACH_PID" 2>/dev/null || true
  [[ -n "$UP_PID" ]] && kill "$UP_PID" 2>/dev/null || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

make -s build
go build -o "$TMP_DIR/fakeupstream" ./benchmarks/fakeupstream

"$TMP_DIR/fakeupstream" -listen 127.0.0.1:19001 -latency-ttft 0ms -tokens 10 -tps 10000 >"$TMP_DIR/up.log" 2>&1 &
UP_PID=$!
sleep 0.3

cat > "$TMP_DIR/tachyon.yaml" <<'EOF'
server:
  listen: 127.0.0.1:18081
  shutdown_timeout: 5s
  drain_delay: 0s
providers:
  - name: fake
    type: openai
    base_url: http://127.0.0.1:19001/v1
    api_key: sk-fake
models:
  - name: gpt-4o
    strategy: weighted
    targets:
      - provider: fake
        upstream_model: gpt-4o
        weight: 1
log:
  level: warn
  format: json
EOF

./bin/tachyon serve -config "$TMP_DIR/tachyon.yaml" >"$TMP_DIR/tach.log" 2>&1 &
TACH_PID=$!
sleep 0.5

read_rss_kb() {
  local pid="$1"
  if [[ -r "/proc/${pid}/status" ]]; then
    awk '/VmRSS:/ {print $2}' "/proc/${pid}/status"
  else
    ps -o rss= -p "$pid" | tr -d ' '
  fi
}

IDLE_RSS_KB="$(read_rss_kb "$TACH_PID")"

echo "--- Warmup ---"
./bin/tachyon bench -url http://127.0.0.1:19001 -c 10 -n 200 >/dev/null
./bin/tachyon bench -url http://127.0.0.1:18081 -c 10 -n 200 >/dev/null

echo "--- Direct fakeupstream (c=${CONCURRENCY}, n=${REQUESTS}) ---"
DIRECT_OUT="$(./bin/tachyon bench -url http://127.0.0.1:19001 -c "$CONCURRENCY" -n "$REQUESTS")"
echo "$DIRECT_OUT"

echo "--- Through Tachyon (c=${CONCURRENCY}, n=${REQUESTS}) ---"
TACH_OUT="$(./bin/tachyon bench -url http://127.0.0.1:18081 -c "$CONCURRENCY" -n "$REQUESTS")"
echo "$TACH_OUT"

LOAD_RSS_KB="$(read_rss_kb "$TACH_PID")"
echo "Tachyon RSS: idle=${IDLE_RSS_KB} KiB, under_load=${LOAD_RSS_KB} KiB"

if [[ "$WRITE_RESULTS" == "1" ]]; then
  {
    echo "# Tachyon Benchmark Results"
    echo ""
    echo "Captured at: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo ""
    echo "## Machine Spec"
    echo '```'
    lscpu | grep -E 'Model name|CPU\(s\)|Thread|Core' || true
    free -h || true
    echo '```'
    echo ""
    echo "## Direct vs Tachyon (c=${CONCURRENCY}, n=${REQUESTS})"
    echo '```'
    echo "Direct:"
    echo "$DIRECT_OUT"
    echo ""
    echo "Tachyon:"
    echo "$TACH_OUT"
    echo ""
    echo "Tachyon RSS: idle=${IDLE_RSS_KB} KiB, under_load=${LOAD_RSS_KB} KiB"
    echo '```'
  } > "$ROOT_DIR/benchmarks/RESULTS.md"
fi
