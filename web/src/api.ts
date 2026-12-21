export interface OverviewWindow {
  window: string;
  requests: number;
  error_count: number;
  error_rate: number;
  cache_hits: number;
  cache_hit_rate: number;
  failovers: number;
  spend_micro_usd: number;
  prompt_tokens: number;
  completion_tokens: number;
}

export interface LatencyPoint {
  bucket: string;
  count: number;
  duration_p50_ms: number;
  duration_p95_ms: number;
  duration_p99_ms: number;
  ttft_p50_ms: number;
  ttft_p95_ms: number;
  ttft_p99_ms: number;
}

export interface AdminRequestLog {
  id: number;
  ts: string;
  request_id: string;
  key_id?: string;
  model: string;
  provider: string;
  upstream_model: string;
  status: number;
  cache: string;
  failovers: number;
  ttft_ms: number;
  duration_ms: number;
  prompt_tokens: number;
  completion_tokens: number;
  cost_micro_usd: number;
  error?: string;
  kind: string;
  audit_prompt?: unknown;
  audit_response?: unknown;
}

export interface KeyDTO {
  id: string;
  name: string;
  key_prefix: string;
  allowed_models: string[];
  rpm_limit: number;
  tpm_limit: number;
  budget_micro_usd: number;
  spent_micro_usd: number;
  cache_namespace?: string;
  expires_at?: string;
  revoked_at?: string;
  created_at: string;
}

export interface CreateKeyRequest {
  name: string;
  allowed_models: string[];
  rpm_limit: number;
  tpm_limit: number;
  budget_micro_usd: number;
  expires_in?: string;
}

export interface CreateKeyResponse {
  key: string;
  record: KeyDTO;
}

export interface SpendItem {
  group_key: string;
  label: string;
  requests: number;
  spend_micro_usd: number;
  prompt_tokens: number;
  completion_tokens: number;
}

export interface BreakerSnapshot {
  name: string;
  state: number;
  successes: number;
  failures: number;
  consecutive_failures: number;
  trips: number;
  last_failure?: string;
  next_retry_at?: string;
}

export interface ChaosRule {
  id: string;
  provider: string;
  mode: "error_429" | "error_500" | "latency" | "hang" | "drop";
  percent: number;
  latency_ms?: number;
  expires_at: string;
}

export interface ProvidersResponse {
  breakers: BreakerSnapshot[];
  config: { models?: { name: string }[] } | null;
  reload: { version: number; hash: string };
  chaos_enabled: boolean;
  chaos_rules: ChaosRule[];
}

export interface TraceEvent {
  ts: string;
  request_id: string;
  model: string;
  provider: string;
  status: number;
  cache: string;
  failovers: number;
  ttft_ms: number;
  duration_ms: number;
  tokens: number;
  kind: string;
}

const TOKEN_KEY = "tachyon_admin_token";

export function getToken(): string {
  return sessionStorage.getItem(TOKEN_KEY) ?? "";
}

export function setToken(tok: string): void {
  sessionStorage.setItem(TOKEN_KEY, tok);
}

export function clearToken(): void {
  sessionStorage.removeItem(TOKEN_KEY);
}

let onUnauthorized: () => void = () => {};
let onErrorToast: (msg: string) => void = () => {};

export function setAuthHandlers(unauth: () => void, toast: (msg: string) => void): void {
  onUnauthorized = unauth;
  onErrorToast = toast;
}

export async function apiFetch<T>(path: string, init: RequestInit = {}, timeoutMs = 10000): Promise<T> {
  const ctrl = new AbortController();
  const timer = window.setTimeout(() => ctrl.abort(), timeoutMs);
  const headers = new Headers(init.headers);
  const tok = getToken();
  if (tok) headers.set("Authorization", `Bearer ${tok}`);
  if (init.body && !headers.has("Content-Type")) headers.set("Content-Type", "application/json");

  try {
    const resp = await fetch(path, { ...init, headers, signal: ctrl.signal });
    if (resp.status === 401) {
      clearToken();
      onUnauthorized();
      throw new Error("Unauthorized (401)");
    }
    const text = await resp.text();
    if (!resp.ok) {
      let msg = `${resp.status} ${resp.statusText}`;
      try {
        const parsed = JSON.parse(text) as { error?: { message?: string } };
        if (parsed.error?.message) msg = parsed.error.message;
      } catch {
        if (text) msg = text;
      }
      onErrorToast(msg);
      throw new Error(msg);
    }
    return JSON.parse(text) as T;
  } finally {
    window.clearTimeout(timer);
  }
}

export interface PlaygroundMeta {
  provider: string;
  failovers: string;
  cache: string;
  ttftMs: number;
  status: number;
}

export async function runPlaygroundStream(
  virtualKey: string,
  model: string,
  prompt: string,
  onDelta: (chunkText: string) => void,
  signal: AbortSignal
): Promise<PlaygroundMeta> {
  const start = performance.now();
  let ttftMs = 0;
  const resp = await fetch("/v1/chat/completions", {
    method: "POST",
    signal,
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${virtualKey}`
    },
    body: JSON.stringify({
      model,
      stream: true,
      messages: [{ role: "user", content: prompt }]
    })
  });

  const meta: PlaygroundMeta = {
    provider: resp.headers.get("X-Tachyon-Provider") ?? "-",
    failovers: resp.headers.get("X-Tachyon-Failovers") ?? "0",
    cache: resp.headers.get("X-Tachyon-Cache") ?? "-",
    ttftMs: 0,
    status: resp.status
  };

  if (!resp.ok || !resp.body) {
    const errText = await resp.text();
    throw new Error(errText || `HTTP ${resp.status}`);
  }

  const reader = resp.body.getReader();
  const dec = new TextDecoder();
  let buf = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += dec.decode(value, { stream: true });
    let idx: number;
    while ((idx = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, idx).trim();
      buf = buf.slice(idx + 1);
      if (!line.startsWith("data:")) continue;
      const payload = line.slice(5).trim();
      if (payload === "[DONE]") continue;
      try {
        const parsed = JSON.parse(payload) as {
          choices?: { delta?: { content?: string } }[];
        };
        const content = parsed.choices?.[0]?.delta?.content ?? "";
        if (content) {
          if (ttftMs === 0) ttftMs = Math.round(performance.now() - start);
          onDelta(content);
        }
      } catch {
        // Ignore non-JSON keepalives.
      }
    }
  }
  meta.ttftMs = ttftMs;
  return meta;
}
