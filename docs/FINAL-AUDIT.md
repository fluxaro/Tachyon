# Final Security & Release Audit (P36)

## 1. Dependency & Vulnerability Review
- **Direct dependencies (`go list -m -f '{{if not .Indirect}}{{.Path}}{{end}}' all`)**: All direct runtime and test dependencies match the pinned `ALLOWED` list in `CLAUDE.md` (`yaml.v3`, `fsnotify`, `go-redis/v9`, `pgx/v5`, `pgvector-go`, `goose/v3`, `prometheus/client_golang`, `otel` + `sdk` + `otlptracehttp` + `otelhttp`, `x/sync`, `tiktoken-go`, `tiktoken-go-loader`, `testify`, `testcontainers-go`, `goleak`).
- **`govulncheck ./...`**:
  - Reported 0 vulnerabilities in Tachyon or third-party dependencies.
  - Reported 6 standard-library advisories in `go1.27.4` (`GO-2026-7052`, `GO-2026-7049`, `GO-2026-7039`, `GO-2026-7038`, `GO-2026-7037`, plus `net/http` HTTP/2), all fixed in `go1.27.5`. Upgrading the Go toolchain to `>= go1.27.5` resolves them.

## 2. Code Hygiene & Stubs
- **`TODO` / `FIXME` / `panic("not implemented")`**: None found in `cmd/`, `internal/`, or `web/src/`.
- **CLI subcommands (`cmd/tachyon/main.go`)**: All subcommands (`serve`, `version`, `keygen`, `migrate`, `bench`, `healthcheck`) are implemented; zero stubs remain.

## 3. Secrets & Configuration Hygiene
- **`.env.example`**: Contains only placeholder/dev tokens (`sk-replace-me`, `change-me-dev-admin-token`, `tachyon`).
- **Logs / Metrics / Traces**:
  - Virtual keys stored only as SHA-256 hashes; `Config.Redacted()` masks provider API keys, Redis passwords, Postgres DSN passwords, `bootstrap_token`, and `metrics_token`.
  - Prometheus labels validate `model` against known aliases (`"unknown"` fallback); OpenTelemetry spans contain no prompt/response bodies.
  - Admin API uses constant-time `subtle.ConstantTimeCompare`, per-IP rate limiting (`60 req/min`), and no CORS headers.
