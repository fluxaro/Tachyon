#!/usr/bin/env bash
set -euo pipefail

# Burst benchmark using vegeta against Tachyon /v1/chat/completions.
# Usage:
#   TACHYON_KEY=tch-live-... TARGET_URL=http://localhost:8080 ./benchmarks/vegeta/attack.sh

TARGET_URL="${TARGET_URL:-http://localhost:8080}"
TACHYON_KEY="${TACHYON_KEY:?TACHYON_KEY is required}"
RATE="${RATE:-500}"
DURATION="${DURATION:-10s}"
WORKERS="${WORKERS:-500}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

cat > "$TMP_DIR/body.json" <<'EOF'
{"model":"gpt-4o","messages":[{"role":"user","content":"ping"}],"max_tokens":10}
EOF

sed \
  -e "s|{{TARGET_URL}}|$TARGET_URL|g" \
  -e "s|{{TACHYON_KEY}}|$TACHYON_KEY|g" \
  -e "s|{{BODY_FILE}}|$TMP_DIR/body.json|g" \
  benchmarks/vegeta/targets.tmpl > "$TMP_DIR/targets.txt"

vegeta attack \
  -targets="$TMP_DIR/targets.txt" \
  -rate="$RATE" \
  -duration="$DURATION" \
  -max-workers="$WORKERS" \
  | vegeta report
