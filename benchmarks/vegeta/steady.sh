#!/usr/bin/env bash
set -euo pipefail

# Steady-rate non-streaming vegeta attacks at 500, 1000, and 2000 RPS.
# Usage:
#   TACHYON_KEY=tch-live-... TARGET_URL=http://127.0.0.1:8080 ./benchmarks/vegeta/steady.sh

TARGET_URL="${TARGET_URL:-http://127.0.0.1:8080}"
TACHYON_KEY="${TACHYON_KEY:-}"
DURATION="${DURATION:-15s}"
RATES="${RATES:-500 1000 2000}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

cat > "$TMP_DIR/body.json" <<'EOF'
{"model":"gpt-4o","stream":false,"messages":[{"role":"user","content":"ping"}]}
EOF

if [[ -n "$TACHYON_KEY" ]]; then
  cat > "$TMP_DIR/targets.txt" <<EOF
POST ${TARGET_URL}/v1/chat/completions
Content-Type: application/json
Authorization: Bearer ${TACHYON_KEY}
@${TMP_DIR}/body.json
EOF
else
  cat > "$TMP_DIR/targets.txt" <<EOF
POST ${TARGET_URL}/v1/chat/completions
Content-Type: application/json
@${TMP_DIR}/body.json
EOF
fi

for rate in $RATES; do
  echo "=== Vegeta steady rate: ${rate} req/s (${DURATION}) ==="
  vegeta attack \
    -targets="$TMP_DIR/targets.txt" \
    -rate="${rate}/s" \
    -duration="$DURATION" \
    | vegeta report -type='text,hist[0,1ms,2ms,5ms,10ms,25ms,50ms,100ms,250ms,500ms]'
done
