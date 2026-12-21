# Tachyon

**A single-binary, self-hosted LLM/API gateway in Go with pre-first-byte failover, atomic Redis rate/budget limiting, inline streaming PII redaction, two-tier caching, and an embedded admin dashboard.**

## Features

- **OpenAI-compatible ingress**: `/v1/chat/completions` (streaming SSE and non-streaming), `/v1/embeddings`, and `/v1/models`.
- **Multi-provider adapters**: OpenAI, DeepSeek, generic `openai_compat` (vLLM, etc.), native Anthropic (`/v1/messages`), native Gemini (`generateContent` / `streamGenerateContent`), and native Ollama (`/api/chat`, `/api/embed`).
- **Pre-first-byte failover & circuit breakers**: Weighted or priority routing with per-provider 3-state circuit breakers and TTFT timeouts; retries happen only before any byte is sent to the client.
- **Hot-reloaded YAML config**: `fsnotify` parent-directory watcher + `SIGHUP` with atomic table/breaker swap and `${ENV_VAR}` / `${ENV_VAR:-default}` expansion.
- **Virtual API keys**: `tch-live-...` keys stored as SHA-256 hashes in Postgres with model allowlist globs, expiry, revocation, and mandatory system-prompt injection.
- **Atomic rate & budget guard**: Redis + Lua (`reserve.lua`, `reconcile.lua`, `sweep.lua`) enforcing RPM, estimated TPM, and integer micro-USD budgets with post-stream reconciliation.
- **Streaming PII redaction & re-hydration**: Regex + Luhn + optional entropy redaction before caching/upstream, with chunk-boundary-safe re-hydration on the response stream.
- **Two-tier caching**: L1 exact cache (Redis) + L2 semantic cache (Postgres `pgvector` HNSW) with `X-Tachyon-Cache` (`miss`, `hit-l1`, `hit-l2`, `bypass`) and `X-Tachyon-Cache-Similarity` headers.
- **Observability**: Non-blocking telemetry pipeline (`pgx.CopyFrom` + local spill file), 16 Prometheus metrics at `/metrics`, and OpenTelemetry W3C `traceparent` propagation.
- **Embedded Admin UI & Chaos simulator**: Vanilla TypeScript dashboard served at `/ui/` with live SSE traces, latency percentiles, key management, playground, and opt-in fault injection.

## Architecture

```text
Client (OpenAI SDK / curl)
   |
   v
1. Ingress & Auth       (virtual key SHA-256 lookup, model allowlist, system-prompt injection)
   |
   v
2. Atomic Guard         (Redis + Lua: RPM + estimated TPM + micro-USD reservation)
   |
   v
3. Privacy Filter       (deterministic PII/secret redaction -> request-scoped Mapping)
   |
   v
4. Cache Lookup         (L1 Redis exact -> L2 pgvector semantic; hit: replay + Release)
   |
   v
5. Smart Router         (weighted/priority ordering + per-provider 3-state circuit breaker)
   |
   v
6. Stream Engine        (pre-first-byte failover, SSE pass-through, inline PII re-hydration)
   |
   v
7. Async Telemetry      (bounded channel -> worker pool -> pgx.CopyFrom + Reconcile)
```

## 60-Second Quickstart

```bash
cp tachyon.example.yaml tachyon.yaml
cp .env.example .env
# Edit .env and tachyon.yaml with your upstream API key(s)
docker compose up -d
```

Verify health and open the Admin UI:
- Health: `curl http://localhost:8080/healthz`
- Admin UI: `http://localhost:8080/ui/`

## Virtual Key Walkthrough

1. Run migrations (already handled by the `migrate` service in Compose):
   ```bash
   tachyon migrate up -config tachyon.yaml
   ```
2. Mint a virtual key:
   ```bash
   tachyon keygen -config tachyon.yaml -name demo -models "gpt-*" -rpm 60 -tpm 100000 -budget-usd 5 -expires 720h
   ```
3. Copy the printed `tch-live-...` token (shown once).

## Client Examples (Drop-In `base_url` Change)

### curl
```bash
curl http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer $TACHYON_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"Hello!"}]}'
```

### Python (`openai`)
```python
from openai import OpenAI

client = OpenAI(base_url="http://localhost:8080/v1", api_key="tch-live-...")
resp = client.chat.completions.create(
    model="gpt-4o",
    messages=[{"role": "user", "content": "Hello!"}],
)
print(resp.choices[0].message.content)
```

### JavaScript / TypeScript (`openai`)
```ts
import OpenAI from "openai";

const client = new OpenAI({ baseURL: "http://localhost:8080/v1", apiKey: "tch-live-..." });
const resp = await client.chat.completions.create({
  model: "gpt-4o",
  messages: [{ role: "user", content: "Hello!" }],
});
console.log(resp.choices[0]?.message?.content);
```

## Config Reference (`tachyon.yaml`)

| Section | Fields |
| --- | --- |
| `server` | `listen`, `read_header_timeout`, `idle_timeout`, `max_body_bytes`, `shutdown_timeout`, `drain_delay` |
| `providers[]` | `name`, `type` (`openai`\|`anthropic`\|`gemini`\|`deepseek`\|`ollama`\|`openai_compat`), `base_url`, `api_key`, `timeout`, `ttft_timeout`, `headers`, `max_idle_conns` |
| `models[]` | `name`, `strategy` (`weighted`\|`priority`), `targets[]` (`provider`, `upstream_model`, `weight`, `priority`, `input_price_per_mtok_usd`, `output_price_per_mtok_usd`), `shadow` (`provider`, `upstream_model`, `percent`, `max_concurrent`) |
| `redis` | `addr`, `password`, `db` |
| `postgres` | `dsn` |
| `limits` | `default_rpm`, `default_tpm`, `default_budget_usd` |
| `privacy` | `enabled`, `detectors[]` |
| `cache` | `l1_enabled`, `l1_ttl`, `l2_enabled`, `l2_threshold`, `l2_embedding_model` |
| `telemetry` | `queue_size`, `batch_size`, `flush_interval`, `otlp_endpoint` |
| `admin` | `enabled`, `bootstrap_token`, `metrics_token`, `chaos_enabled` |
| `log` | `level`, `format` |

## Caching Behaviour & Headers

- Every `/v1/chat/completions` response sets `X-Tachyon-Cache: miss | hit-l1 | hit-l2 | bypass`.
- `hit-l2` also sets `X-Tachyon-Cache-Similarity`.
- Cached entries store the **redacted (placeholder)** form and are re-hydrated per request with the caller's own PII mapping.
- Cache hits still enforce virtual-key auth, model allowlists, and RPM accounting, while releasing reserved tokens and budget (`cost_micro_usd = 0`).

## PII Redaction & Limits

Default detectors: `private_key`, `jwt`, `api_key`, `credit_card` (Luhn-checked), `email`. Opt-in detectors: `us_ssn`, `phone`, `high_entropy` (Shannon >= 4.0 bits/char, len >= 24).

**What it does NOT catch**: free-form names, street addresses, medical/contextual PHI, secrets encoded in non-text modalities (images), or arbitrary non-standard tokens when `high_entropy` is disabled.

## Failover & Chaos Demo

1. Enable `admin.chaos_enabled: true` in `tachyon.yaml` (disabled by default).
2. Open `http://localhost:8080/ui/`, sign in with `admin.bootstrap_token`, and open **Chaos**.
3. Inject `error_500` (100%, `2m`) on your primary provider, then send a request in **Playground** — Tachyon fails over pre-first-byte and returns `X-Tachyon-Failovers: 1` from the secondary provider.

## Provider Compatibility Matrix

| Feature | OpenAI / DeepSeek / Ollama | Anthropic | Gemini |
| --- | --- | --- | --- |
| Streaming & non-streaming chat | Yes | Yes | Yes |
| Parallel streaming `tool_calls` | Yes | Yes (`tool_use` / `input_json_delta`) | Yes (`functionCall`) |
| `response_format` (`json_object` / `json_schema`) | Yes | Translated | Yes (`responseMimeType` / `responseSchema`) |
| Vision / multimodal (`image_url` + `data:` base64) | Yes | Yes (`image` block) | Yes (`inlineData` / `fileData`) |
| Embeddings (`/v1/embeddings`) | Yes | No | Yes |
| Native `/v1/messages` ingress | Yes (translated) | Yes | Yes (translated) |

## Graceful Degradation Matrix

| Missing Dependency | Behaviour |
| --- | --- |
| No Redis | Rate/budget limiter disabled; L1 exact cache disabled; gateway continues routing. |
| No Postgres | Virtual-key DB auth, `request_logs` persistence, and L2 semantic cache disabled. |

## Benchmarks

See [benchmarks/README.md](benchmarks/README.md) for methodology and reproducible `fakeupstream`, `k6`, `vegeta`, and `make bench-e2e` instructions.

## Limitations & Contributing

- `semantic_cache.embedding` uses a fixed `vector(1536)` column (`0004_semantic_cache.sql`); changing dimensions (e.g. `nomic-embed-text` 768) requires a new migration.
- Telemetry delivery is at-least-once; startup spill replay may duplicate rows on partial failures.
- Contributions: run `make fmt vet lint test` before opening a PR. Licensed under [Apache-2.0](LICENSE).
