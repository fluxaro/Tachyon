# Contributing to Tachyon

Thank you for your interest in contributing to Tachyon!

## Prerequisites

- **Go** (version specified in `go.mod`)
- **Node.js 22+** and `npm` (for the embedded Admin UI in `web/`)
- **Docker** and **Docker Compose** (for local Postgres + `pgvector`, Redis, and integration tests)
- **golangci-lint** (for linting)

## Local Development Setup

1. Fork and clone the repository:
   ```bash
   git clone https://github.com/fluxaro/Tachyon.git
   cd Tachyon
   ```

2. Copy the example configuration and environment files:
   ```bash
   cp tachyon.example.yaml tachyon.yaml
   cp .env.example .env
   ```

3. Start local Redis and Postgres (`pgvector`):
   ```bash
   make dev-up
   ```

4. Build the Admin UI and run database migrations:
   ```bash
   make web
   go run ./cmd/tachyon migrate up -config tachyon.yaml
   ```

5. Start the gateway:
   ```bash
   go run ./cmd/tachyon serve -config tachyon.yaml
   ```

   For frontend development with hot reload, run Vite in `web/` (`npm run dev`), which proxies `/admin/api` and `/v1` to the Go server.

## Testing & Verification

Before opening a pull request, run the full check suite:

```bash
make fmt vet lint test
```

If you have Docker running and want to run integration tests (which use `testcontainers-go`):

```bash
make test-integration
```

For TypeScript checks in the Admin UI:

```bash
cd web && npx tsc --noEmit && npm run build
```

## Pull Request Guidelines

- Keep PRs focused on a single concern (bug fix, feature, or refactor).
- Add or update unit/integration tests for behavioral changes.
- Ensure `make fmt vet lint test` passes with zero warnings or errors.
- Do not commit `.env`, `*.local.yaml`, `bin/`, or built `web/dist/*` assets (except `web/dist/.gitkeep`).
- Update `README.md` or `CHANGELOG.md` if your change affects user-facing configuration, CLI flags, or API behavior.

## License

By contributing to Tachyon, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
