# Tachyon Roadmap

Planned features and improvements beyond the M1–M4 foundation (`P01`–`P36`).

## High-Impact Quick Wins (Target: `v0.1.0`)

- [x] **Native Anthropic `/v1/messages` Ingress**
  - Expose native `/v1/messages` ingress alongside `/v1/chat/completions` so tools like Claude Code, Anthropic SDKs, and Cursor/Cline can point directly at Tachyon.

- [x] **Webhook / Alerting on Budget & Circuit Breakers**
  - Fire webhooks (Slack, Discord, or generic HTTP) when a virtual key reaches budget thresholds (e.g., 80% / 100%) or when a provider circuit breaker trips.

- [x] **Request/Response Audit & Replay Mode**
  - Optional per-key flag to store full redacted prompts and responses for debugging or compliance, plus a **Replay in Playground** action in `/ui/` from any trace row.

- [x] **Tool-Calling & Multimodal Parity Verification**
  - Verify streaming `tool_calls` (including parallel tool calls), `response_format` / structured outputs, and vision/image inputs translate cleanly across OpenAI, Anthropic, and Gemini, and document the compatibility matrix in `README.md`.

## Bigger Differentiators (Target: `v0.2+`)

- [x] **Smart / Cost-Based Prompt Routing**
  - Route simple prompts to cheaper or local models (e.g., `gpt-4o-mini`, `deepseek-chat`, local Ollama) and complex prompts to frontier models using rules (token count, regex, or a fast classifier).

- [x] **Guardrails & Content Policy Hooks**
  - Extend beyond PII redaction with prompt-injection detection, topic/keyword blocking, or external guardrail/moderation endpoint hooks before forwarding upstream.

- [x] **Batch / Async Queue Endpoint**
  - Support `/v1/batches` or an async job queue for offline/bulk workloads that can use spare or cheaper capacity without blocking live traffic.

- [x] **Multi-Tenancy & OIDC/SSO for the Admin UI**
  - Add teams/orgs, per-team virtual-key scoping, and OIDC/SSO login for `/ui/` (replacing single `bootstrap_token`-only access for team environments).

- [x] **Prompt Templates & Versioning**
  - Store named, versioned system prompts/templates in Postgres so client apps can reference a template ID + variables instead of hardcoding prompts.
