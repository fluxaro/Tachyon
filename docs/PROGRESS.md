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
- [ ] P25
- [ ] P26
- [ ] P27

### M4: Caching, UI, release
- [ ] P28
- [ ] P29
- [ ] P30
- [ ] P31
- [ ] P32
- [ ] P33
- [ ] P34
- [ ] P35
- [ ] P36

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
