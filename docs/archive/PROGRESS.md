# Tachyon Progress

## Checklist

### M1: Core proxy & SSE
- [x] P01
- [x] P02
- [x] P03
- [x] P04
- [x] P05
- [x] P06
- [x] P07
- [x] P08
- [x] P09

### M2: Failover & multi-provider
- [x] P10
- [x] P11
- [x] P12
- [x] P13
- [x] P14
- [x] P15
- [x] P16
- [x] P17

### M3: Guardrails & telemetry
- [x] P18
- [x] P19
- [x] P20
- [x] P21
- [x] P22
- [x] P23
- [x] P24
- [x] P25
- [x] P26
- [x] P27

### M4: Caching, UI, release
- [x] P28
- [x] P29
- [x] P30
- [x] P31
- [x] P32
- [x] P33
- [x] P34
- [x] P35
- [x] P36

## Decisions log
- P03: `providers[].base_url` is required for `openai_compat` and validated for http/https scheme+host whenever non-empty.
- P07: `Server.Addr()` returns `string` (bound `ln.Addr().String()`, or `""` before `Run` listens).
- P09: `keygen`, `migrate`, and `bench` CLI subcommands are temporary stubs printing `"not available yet"` and exiting with code 2 until their respective tasks.
- P14: `X-Tachyon-Attempts` response header carries the integer count of failed attempts; `Server.Deps.MaxAttempts` defaults to 3.
- P18: `semantic_cache.embedding` uses a fixed `vector(1536)` column in `0004_semantic_cache.sql`; changing the embedding dimension requires a new migration (verified at startup by `store.VerifyVectorDimension`).
- P19: When `Authenticator` has no DB store (`store == nil`), it verifies against `Options.StaticKeys`; when `Gateway` `Deps.Auth == nil`, API routes pass through for single-user M1 deployments.
- P20: `limiter.Options.FailMode` defaults to `FailClosed` (503 when Redis is unreachable); abandoned reservations are tracked in `{<keyID>}:resvs` and reclaimed by `sweep.lua`.
- P21: Default enabled privacy detectors are `private_key`, `jwt`, `api_key`, `credit_card`, `email`; `us_ssn`, `phone`, and `high_entropy` (Shannon >= 4.0 bits/char, len >= 24; can false-positive on benign base64/hashes) are opt-in.
- P24: Telemetry pipeline provides at-least-once delivery; `request_logs` does not enforce `request_id` uniqueness, so startup spill replay may duplicate rows after partial failures.
- P25: Shadow mirroring runs non-streamed after primary commit with a bounded semaphore (`max_concurrent` default 8, timeout 60s), skips tool requests and `metadata.no_shadow=true`, and logs cost to `request_logs` (`kind='shadow'`, `output_chars`, `primary_provider`, `primary_model`) with `SpendMicroUSD=0` on the client key.
- P26: Measured E2E results (`-race`): 5 consecutive `make test-e2e` runs passed (2000-req added latency p50: 0.91–1.16ms, p99: 1.47–2.53ms); `TestM3E2E` 500-goroutine burst yielded exact 100×200 / 400×429, Redis budget=2000, `request_logs`=100, and 0 leaked `resv:*` keys after streaming disconnects.
- P28: L1 cache `MaxTemp` defaults to nil (any temperature cached when exact-matched), `AllowImages` defaults to false, and `Namespace` defaults to `Principal.KeyID` unless `CacheNamespace` is explicitly configured; `Entry` stores `Chunks` so stream and non-stream requests share cached entries.
- P29: L2 `Embedder` uses consumer-side `EmbedPlanner`/`EmbedBreaker` interfaces (decoupled from `router` package), `CanonicalEmbedText` formats `role: text` over system + last 6 non-system messages truncated to 4000 runes, and `ReplayStreamL2` chunks text by whitespace-preserving words at `60` tokens/sec (+-20% jitter).
- P30: Added `Principal.Metadata` parsing in `internal/auth/auth.go`, `L1`/`L2`/`CacheConfig` fields on `gateway.Deps`/`Server` in `internal/gateway/server.go`, `Reloader.CacheConfig()` in `internal/gateway/reload.go`, and cache step-4 hooks in `internal/gateway/chat.go` so `metadata.cache="off"` and hot-reloadable cache toggles apply cleanly.
- P31: Added `admin.metrics_token` to `config.AdminConfig` (with `Redacted()` masking) and wrapped `provider.NewHTTPClient` transport with `otelhttp.NewTransport` (preserving `CloseIdleConnections`) for upstream `traceparent` propagation.
- P32: Added `admin.chaos_enabled` to `config.AdminConfig`, migration `0006_request_logs_admin_idx.sql`, and consumer-side `BreakerSnapshotter`/`ConfigSource` interfaces in `internal/admin` to avoid cyclic imports with `gateway`.
- P34: Added `server.drain_delay` (`config.ServerConfig.DrainDelay`), `/ui/` + `/` HTML redirect in `gateway.Server`, and full graceful startup/shutdown wiring in `cmd/tachyon/serve.go` with `tachyon bench` in `cmd/tachyon/bench.go`.
