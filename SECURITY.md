# Security Policy

## Threat Model Summary

Tachyon sits between untrusted/multi-tenant API clients and upstream LLM providers:
- **Tenant isolation**: Virtual keys are scoped by `allowed_models`, `rpm_limit`, `tpm_limit`, `budget_micro_usd`, and `cache_namespace` (defaulting to `key_id` so caches are never shared across keys unless explicitly configured).
- **Admin vs. data plane separation**: `/admin/api/*` uses `admin.bootstrap_token` (constant-time `subtle.ConstantTimeCompare`), per-IP rate limiting (60 req/min), no CORS, and no shared credentials with virtual keys. `/metrics` supports an independent `admin.metrics_token`.
- **Chaos isolation**: Fault injection (`admin.chaos_enabled`) is off by default and returns `404` unless explicitly enabled.

## Secret Handling

- Virtual keys (`tch-live-...`) are generated using `crypto/rand` rejection sampling, displayed once at creation, and stored only as `key_prefix` + SHA-256 `key_hash`.
- Upstream provider keys and tokens are configured via `${ENV_VAR}` expansion in `tachyon.yaml`.
- `Config.Redacted()` masks provider API keys, Redis passwords, Postgres DSN passwords, and admin/metrics tokens before exposure in logs or `/admin/api/providers`.
- Request/response bodies and PII mappings are never logged, traced in OpenTelemetry attributes, or labeled in Prometheus metrics.

## Reporting a Vulnerability

Please report security issues privately via [GitHub Security Advisories](https://github.com/fluxaro/Tachyon/security/advisories/new) rather than opening a public issue. Include reproduction steps, affected versions, and impact.

## Production Hardening Checklist

1. **TLS termination**: Run Tachyon behind a reverse proxy (Envoy, Caddy, Nginx, ALB) terminating TLS 1.2+.
2. **Admin token rotation**: Rotate `admin.bootstrap_token` and `admin.metrics_token` regularly via environment variables and restart/reload.
3. **Network policies**: Restrict `/admin/api/*`, `/ui/`, and `/metrics` to internal management CIDRs; never expose Redis (`6379`) or Postgres (`5432`) publicly.
4. **Disable chaos in production**: Keep `admin.chaos_enabled: false`.
5. **Read-only root filesystem**: Run the container with `read_only: true` and mount a dedicated writable volume for spill logs.
