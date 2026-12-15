# Tachyon: project memory (read fully before every task)

## What this is
Tachyon is a single-binary, self-hosted LLM/API gateway in Go. It exposes an OpenAI-compatible API (/v1/chat/completions, /v1/embeddings, /v1/models) and proxies to OpenAI, Anthropic, Gemini, DeepSeek and local Ollama/vLLM. Features: pre-first-byte failover, per-provider circuit breakers, hot-reloaded YAML config, virtual API keys, atomic Redis+Lua rate/budget limiting (RPM, TPM, USD), streaming PII redaction with re-hydration, L1 exact cache (Redis) + L2 semantic cache (pgvector), non-blocking telemetry, Prometheus + OpenTelemetry, embedded admin dashboard with a chaos simulator.

## HARD RULES (never break)
1. NO web search, NO fetching URLs, NO browsing. You already know Go and these libraries. If unsure of a library API, run `go doc <pkg> <Symbol>` or read the source under `$(go env GOMODCACHE)`. Never guess a signature.
2. Only use dependencies from the ALLOWED list below. Need something else? STOP and ask; do not add it.
3. Only touch files the current task names. If you believe another file must change, stop and say why.
4. No placeholder code: no `TODO`, no `panic("not implemented")`, no stubbed returns, no fake data. If a task is too big, implement a complete smaller slice and say what remains.
5. Never invent behaviour not in the task or this file. Ambiguity: pick the simplest option, record it in docs/PROGRESS.md under "Decisions log", and continue.
6. Money is integer micro-USD (int64). Never use float for money or token counts.
7. Secrets (API keys, virtual keys, PII) must never appear in logs, errors, metrics labels or traces. Virtual keys are stored only as SHA-256 hashes.
8. Every goroutine must have an owner, a context, and a shutdown path. Every channel has a documented owner and close rule.
9. Library code in internal/ never calls os.Exit or log.Fatal. Only cmd/tachyon/main.go may.

## Stack (pinned)
- Go 1.23+, module github.com/fluxaro/tachyon
- Stdlib first: net/http (Go 1.22+ ServeMux patterns like "POST /v1/chat/completions"), log/slog, context, sync, sync/atomic, bufio, embed, crypto/*, regexp, encoding/json, flag.
- ALLOWED third-party deps (nothing else):
  gopkg.in/yaml.v3, github.com/fsnotify/fsnotify, github.com/redis/go-redis/v9, github.com/jackc/pgx/v5 (+pgxpool), github.com/pgvector/pgvector-go, github.com/pressly/goose/v3, github.com/prometheus/client_golang, go.opentelemetry.io/otel (+sdk, +exporters/otlp/otlptrace/otlptracehttp, +contrib/instrumentation/net/http/otelhttp), golang.org/x/sync (errgroup, singleflight), github.com/pkoukk/tiktoken-go and github.com/pkoukk/tiktoken-go-loader (offline BPE, required so the binary never downloads files at runtime).
  Test-only: github.com/stretchr/testify, github.com/testcontainers/testcontainers-go (+modules/redis, +modules/postgres), go.uber.org/goleak.
- Frontend: TypeScript + Vite, vanilla (no React/Vue). Output to web/dist, embedded with //go:embed all:web/dist.
- Dev tooling: golangci-lint, vegeta, k6, docker compose.

## Request pipeline (order is fixed)
1 Ingress & Auth (virtual key lookup, model allowlist, expiry, system-prompt injection)
2 Atomic Guard (Redis Lua: RPM + estimated TPM + USD reservation)
3 Privacy Filter (redact PII/secrets in prompt, build placeholder map)
4 Cache lookup (L1 Redis exact, then L2 pgvector semantic). On hit: replay, refund reservation, skip upstream
5 Smart Router (weighted choice + circuit breaker per provider)
6 Stream Engine (pre-first-byte failover, SSE pass-through, inline PII re-hydration, TTFT meter)
7 Async pipeline (bounded channel, cap 10000, worker pool, batch pgx.CopyFrom) + post-stream limiter reconciliation

## Canonical types (internal/provider/types.go, source of truth)
- Canonical wire format = OpenAI chat.completion / chat.completion.chunk JSON.
- ChatRequest, ChatResponse, Chunk, Usage{PromptTokens, CompletionTokens, TotalTokens int}, Message{Role, Content, ...}.
- Provider interface (pull-based, NOT channel-based, so failover and backpressure stay simple):
    type Provider interface {
        Name() string
        Chat(ctx context.Context, req *ChatRequest) (*ChatResponse, error)
        ChatStream(ctx context.Context, req *ChatRequest) (Stream, error)
        Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error)
    }
    type Stream interface {
        Recv() (*Chunk, error) // io.EOF at normal end
        Usage() *Usage         // valid after EOF, nil if upstream gave none
        Close() error
    }
- Errors: *ProviderError{Provider string, Status int, Retryable bool, Err error}. Retryable = 429, 500, 502, 503, 504, timeouts, connection errors. NOT retryable = 400, 401, 403, 404, 422.

## Conventions
- Package layout is fixed (see tree). One responsibility per package. internal/ packages must not import each other cyclically: dependency direction is gateway -> {auth, limiter, privacy, cache, router, telemetry, admin} -> provider -> stream; internal/store is used by {auth, cache, telemetry, admin} and cmd/tachyon. provider must not import router/gateway.
- Constructors: NewX(deps, opts) returning concrete types; define small interfaces at the consumer side.
- Errors: wrap with %w, no panics for control flow, sentinel errors exported as ErrX. API errors returned to clients use the OpenAI error JSON shape {"error":{"message","type","code"}}.
- Context first param. No globals except metrics registered once in telemetry.
- Logging: slog JSON, include request_id. Never log bodies.
- Doc comment on every exported symbol. Files stay under ~400 lines; split if bigger.
- Config via tachyon.yaml with ${ENV_VAR} expansion for secrets.
- Time: inject a Clock interface (or func() time.Time) wherever time matters so tests are deterministic.

## Testing methods (required for every task)
- Table-driven unit tests, t.Parallel() where safe, `-race` always.
- Upstreams are faked with net/http/httptest (SSE servers that can delay, split chunks mid-line, return 429/500, hang, or drop the connection).
- Redis and Postgres tests use testcontainers-go (redis:7, pgvector/pgvector:pg16). Tag them `//go:build integration` and run via `make test-integration`. Unit tests must run with no Docker.
- goleak.VerifyTestMain in every package that starts goroutines.
- Fuzz tests (`func FuzzX`) for: SSE parser, redactor, rehydrator, config parser, cache-key canonicalizer.
- Benchmarks (`func BenchmarkX` with b.ReportAllocs()) for: SSE read/write loop, redactor, router pick, cache key hashing.
- Golden files in testdata/ for provider request/response translation.
- Concurrency tests: limiter must show zero budget leak with 500 goroutines.

## Definition of done (every task)
`gofmt -l .` prints nothing; `go vet ./...` clean; `golangci-lint run` clean; `go test -race ./...` passes; new exported API has doc comments; docs/PROGRESS.md item ticked and any decisions appended. Final reply to the user: max 10 lines (what was built, files changed, how to run the checks, anything deferred).

## Milestones
M1 Core proxy & SSE (P01-P09). M2 Failover & multi-provider (P10-P17). M3 Guardrails & telemetry (P18-P27). M4 Caching, UI, release (P28-P36).
