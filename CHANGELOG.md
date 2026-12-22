# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-22

### Added
- OpenAI-compatible ingress (`/v1/chat/completions`, `/v1/embeddings`, `/v1/models`) and native Anthropic `/v1/messages` ingress.
- Multi-provider adapters for OpenAI, Anthropic, Gemini, DeepSeek, Ollama, and generic `openai_compat`.
- Pre-first-byte failover, weighted/priority routing, and per-provider 3-state circuit breakers.
- Hot-reloaded YAML configuration via `fsnotify` and `SIGHUP`.
- Virtual API keys (`tch-live-...`) in Postgres with model allowlist globs, expiry, revocation, and system-prompt injection.
- Atomic Redis + Lua rate and micro-USD budget limiting with post-stream reconciliation.
- Inline streaming PII redaction and chunk-boundary-safe re-hydration.
- Two-tier caching: L1 exact cache (Redis) and L2 semantic cache (Postgres `pgvector` HNSW).
- Non-blocking telemetry pipeline, Prometheus `/metrics`, and OpenTelemetry `traceparent` propagation.
- Embedded Admin UI (`/ui/`) with live SSE traces, key management, playground, and opt-in chaos fault injection.
