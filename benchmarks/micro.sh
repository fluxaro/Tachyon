#!/usr/bin/env bash
set -euo pipefail

# Collects Go microbenchmarks into benchmarks/micro.txt in benchstat-compatible format.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

go test -run='^$' -bench=. -benchmem -count=5 ./... | tee benchmarks/micro.txt
echo "Saved microbenchmarks to benchmarks/micro.txt"
