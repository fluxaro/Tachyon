#!/usr/bin/env bash
set -euo pipefail

# Optional side-by-side comparison against LiteLLM proxy using the same fakeupstream.
# Requires: docker and LITELLM_IMAGE (e.g. ghcr.io/berriai/litellm:main-stable).

if ! command -v docker >/dev/null 2>&1; then
  echo "docker not found; skipping LiteLLM comparison"
  exit 0
fi

if [[ -z "${LITELLM_IMAGE:-}" ]]; then
  echo "LITELLM_IMAGE not set; skipping LiteLLM comparison"
  echo "Usage: LITELLM_IMAGE=ghcr.io/berriai/litellm:main-stable ./benchmarks/compare-litellm.sh"
  exit 0
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

TMP_DIR="$(mktemp -d)"
UP_PID=""
TACH_PID=""
LITELLM_CID=""
cleanup() {
  [[ -n "$LITELLM_CID" ]] && docker rm -f "$LITELLM_CID" >/dev/null 2>&1 || true
  [[ -n "$TACH_PID" ]] && kill "$TACH_PID" 2>/dev/null || true
  [[ -n "$UP_PID" ]] && kill "$UP_PID" 2>/dev/null || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

make -s build
go build -o "$TMP_DIR/fakeupstream" ./benchmarks/fakeupstream
"$TMP_DIR/fakeupstream" -listen 0.0.0.0:19002 -latency-ttft 0ms -tokens 10 -tps 10000 >"$TMP_DIR/up.log" 2>&1 &
UP_PID=$!
sleep 0.3

cat > "$TMP_DIR/tachyon.yaml" <<'EOF'
server:
  listen: 127.0.0.1:18082
  shutdown_timeout: 5s
  drain_delay: 0s
providers:
  - name: fake
    type: openai
    base_url: http://127.0.0.1:19002/v1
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

cat > "$TMP_DIR/litellm.yaml" <<'EOF'
model_list:
  - model_name: gpt-4o
    litellm_params:
      model: openai/gpt-4o
      api_base: http://host.docker.internal:19002/v1
      api_key: sk-fake
EOF

LITELLM_CID="$(docker run -d --add-host=host.docker.internal:host-gateway -p 127.0.0.1:18083:4000 -v "$TMP_DIR/litellm.yaml:/app/config.yaml:ro" "$LITELLM_IMAGE" --config /app/config.yaml --port 4000)"
sleep 5

TACH_RES="$(./bin/tachyon bench -url http://127.0.0.1:18082 -c 50 -n 1000 | tr '\n' ';')"
LITE_RES="$(./bin/tachyon bench -url http://127.0.0.1:18083 -c 50 -n 1000 | tr '\n' ';')"

echo "| Proxy | Measured Output |"
echo "| --- | --- |"
echo "| Tachyon | ${TACH_RES} |"
echo "| LiteLLM (${LITELLM_IMAGE}) | ${LITE_RES} |"
