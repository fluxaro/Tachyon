import {
  apiFetch,
  getToken,
  runPlaygroundStream,
  type AdminRequestLog,
  type ChaosRule,
  type CreateKeyResponse,
  type KeyDTO,
  type LatencyPoint,
  type OverviewWindow,
  type ProvidersResponse,
  type SpendItem,
  type TraceEvent
} from "./api";
import { renderLineChart } from "./chart";
import { clear, el, fmtPct, fmtUSD } from "./dom";

export type Cleanup = () => void;

export async function renderOverview(root: HTMLElement): Promise<Cleanup> {
  const data = await apiFetch<{ windows: OverviewWindow[] }>("/admin/api/overview");
  clear(root);
  root.appendChild(el("div", { class: "header-row" }, el("h1", null, "Overview")));
  const grid = el("div", { class: "grid" });
  for (const w of data.windows) {
    grid.appendChild(
      el(
        "section",
        { class: "card stack", "aria-label": `Window ${w.window}` },
        el("div", { class: "muted mono" }, `Last ${w.window}`),
        el("div", { class: "metric-val" }, `${w.requests} reqs`),
        el("div", { class: "mono" }, `Errors: ${w.error_count} (${fmtPct(w.error_rate)})`),
        el("div", { class: "mono" }, `Cache hits: ${w.cache_hits} (${fmtPct(w.cache_hit_rate)})`),
        el("div", { class: "mono" }, `Failovers: ${w.failovers}`),
        el("div", { class: "mono" }, `Spend: ${fmtUSD(w.spend_micro_usd)}`),
        el("div", { class: "mono" }, `Tokens: ${w.prompt_tokens + w.completion_tokens}`)
      )
    );
  }
  root.appendChild(grid);
  return () => {};
}

export async function renderRequests(root: HTMLElement): Promise<Cleanup> {
  let model = "";
  let status = "";
  let beforeStack: number[] = [];
  let currentBefore = 0;

  const modelInput = el("input", { placeholder: "Filter model", "aria-label": "Filter model" });
  const statusInput = el("input", { placeholder: "Status (e.g. 200)", "aria-label": "Filter status", style: "width:140px" });
  const tbody = el("tbody");
  const nextBtn = el("button", { type: "button" }, "Next page");
  const prevBtn = el("button", { type: "button" }, "First page");

  const openDrawer = async (reqId: string) => {
    const res = await apiFetch<{ rows: AdminRequestLog[] }>(`/admin/api/requests/${encodeURIComponent(reqId)}`);
    const backdrop = el("div", { class: "drawer-backdrop", role: "dialog", "aria-modal": "true", "aria-label": "Request details" });
    const closeBtn = el("button", { type: "button" }, "Close");
    const close = () => backdrop.remove();
    closeBtn.addEventListener("click", close);
    backdrop.addEventListener("click", (ev) => {
      if (ev.target === backdrop) close();
    });
    const primary = res.rows[0];
    const replayBtn = el("button", { class: "primary", type: "button" }, "Replay in Playground");
    replayBtn.addEventListener("click", () => {
      let promptText = "";
      const ap = primary?.audit_prompt as { messages?: Array<{ role?: string; content?: unknown }> } | undefined;
      if (ap?.messages && ap.messages.length > 0) {
        const lastUser = [...ap.messages].reverse().find((m) => m.role === "user") ?? ap.messages[ap.messages.length - 1];
        if (lastUser) {
          promptText = typeof lastUser.content === "string" ? lastUser.content : JSON.stringify(lastUser.content ?? "");
        }
      }
      sessionStorage.setItem("tachyon_replay", JSON.stringify({ model: primary?.model ?? "", prompt: promptText }));
      close();
      location.hash = "#/playground";
    });
    const drawer = el(
      "div",
      { class: "drawer stack" },
      el("div", { class: "header-row" }, el("h2", null, `Request ${reqId}`), el("div", { class: "row" }, replayBtn, closeBtn)),
      el("pre", { class: "stream-out" }, JSON.stringify(res.rows, null, 2))
    );
    backdrop.appendChild(drawer);
    document.body.appendChild(backdrop);
  };

  const load = async () => {
    const params = new URLSearchParams({ limit: "25" });
    if (currentBefore > 0) params.set("before", String(currentBefore));
    if (model) params.set("model", model);
    if (status) params.set("status", status);

    const data = await apiFetch<{ requests: AdminRequestLog[]; next_before: number }>(`/admin/api/requests?${params.toString()}`);
    clear(tbody);
    for (const r of data.requests) {
      const tr = el(
        "tr",
        { class: "clickable", tabindex: "0" },
        el("td", { class: "mono" }, new Date(r.ts).toLocaleTimeString()),
        el("td", { class: "mono" }, r.request_id),
        el("td", null, r.model),
        el("td", null, r.provider),
        el("td", { class: "mono" }, String(r.status)),
        el("td", { class: "mono" }, r.cache),
        el("td", { class: "mono" }, `${r.duration_ms}ms`),
        el("td", { class: "mono" }, fmtUSD(r.cost_micro_usd))
      );
      tr.addEventListener("click", () => void openDrawer(r.request_id));
      tr.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          void openDrawer(r.request_id);
        }
      });
      tbody.appendChild(tr);
    }
    nextBtn.disabled = data.next_before === 0;
    nextBtn.onclick = () => {
      if (data.next_before > 0) {
        beforeStack.push(currentBefore);
        currentBefore = data.next_before;
        void load();
      }
    };
  };

  const applyBtn = el("button", { class: "primary", type: "button" }, "Apply");
  applyBtn.addEventListener("click", () => {
    model = modelInput.value.trim();
    status = statusInput.value.trim();
    beforeStack = [];
    currentBefore = 0;
    void load();
  });
  prevBtn.addEventListener("click", () => {
    beforeStack = [];
    currentBefore = 0;
    void load();
  });

  clear(root);
  root.appendChild(
    el(
      "div",
      { class: "stack" },
      el("div", { class: "header-row" }, el("h1", null, "Requests"), el("div", { class: "row" }, modelInput, statusInput, applyBtn)),
      el(
        "div",
        { class: "table-wrap" },
        el(
          "table",
          null,
          el(
            "thead",
            null,
            el("tr", null, el("th", null, "Time"), el("th", null, "Request ID"), el("th", null, "Model"), el("th", null, "Provider"), el("th", null, "Status"), el("th", null, "Cache"), el("th", null, "Duration"), el("th", null, "Cost"))
          ),
          tbody
        )
      ),
      el("div", { class: "row" }, prevBtn, nextBtn)
    )
  );
  await load();
  return () => {};
}

export async function renderLatency(root: HTMLElement): Promise<Cleanup> {
  const winSel = el("select", { "aria-label": "Window" }, el("option", { value: "1h" }, "1h"), el("option", { value: "6h" }, "6h"), el("option", { value: "24h" }, "24h"));
  const bktSel = el("select", { "aria-label": "Bucket" }, el("option", { value: "1m" }, "1m"), el("option", { value: "5m" }, "5m"), el("option", { value: "1h" }, "1h"));
  const chartsWrap = el("div", { class: "stack" });

  const load = async () => {
    const data = await apiFetch<{ series: LatencyPoint[] }>(`/admin/api/latency?window=${winSel.value}&bucket=${bktSel.value}`);
    const labels = data.series.map((p) => new Date(p.bucket).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }));
    clear(chartsWrap);
    chartsWrap.appendChild(
      renderLineChart("Request Duration (p50 / p95 / p99)", labels, [
        { label: "p50", values: data.series.map((p) => p.duration_p50_ms), stroke: "#1b6b3a" },
        { label: "p95", values: data.series.map((p) => p.duration_p95_ms), stroke: "#8a5a00", dash: "4 3" },
        { label: "p99", values: data.series.map((p) => p.duration_p99_ms), stroke: "#b00020" }
      ])
    );
    chartsWrap.appendChild(
      renderLineChart("Time To First Token (p50 / p95 / p99)", labels, [
        { label: "p50", values: data.series.map((p) => p.ttft_p50_ms), stroke: "#1b6b3a" },
        { label: "p95", values: data.series.map((p) => p.ttft_p95_ms), stroke: "#8a5a00", dash: "4 3" },
        { label: "p99", values: data.series.map((p) => p.ttft_p99_ms), stroke: "#b00020" }
      ])
    );
  };

  winSel.addEventListener("change", () => void load());
  bktSel.addEventListener("change", () => void load());
  clear(root);
  root.appendChild(el("div", { class: "stack" }, el("div", { class: "header-row" }, el("h1", null, "Latency"), el("div", { class: "row" }, winSel, bktSel)), chartsWrap));
  await load();
  return () => {};
}

export async function renderKeys(root: HTMLElement): Promise<Cleanup> {
  const mintedBanner = el("div", { class: "stack" });
  const tbody = el("tbody");

  const nameIn = el("input", { placeholder: "Key name", required: true });
  const modelsIn = el("input", { placeholder: "Models (comma-sep, e.g. *)", value: "*" });
  const rpmIn = el("input", { type: "number", placeholder: "RPM", value: "60", style: "width:90px" });
  const tpmIn = el("input", { type: "number", placeholder: "TPM", value: "100000", style: "width:110px" });
  const budgetIn = el("input", { type: "number", step: "0.01", placeholder: "Budget USD", value: "5", style: "width:110px" });
  const expIn = el("input", { placeholder: "Expires (e.g. 720h)", value: "720h", style: "width:120px" });

  const load = async () => {
    const data = await apiFetch<{ keys: KeyDTO[] }>("/admin/api/keys");
    clear(tbody);
    for (const k of data.keys) {
      const revokeBtn = el("button", { type: "button", class: "danger" }, k.revoked_at ? "Revoked" : "Revoke");
      revokeBtn.disabled = Boolean(k.revoked_at);
      revokeBtn.addEventListener("click", async () => {
        await apiFetch(`/admin/api/keys/${encodeURIComponent(k.id)}/revoke`, { method: "POST" });
        await load();
      });
      tbody.appendChild(
        el(
          "tr",
          null,
          el("td", null, k.name),
          el("td", { class: "mono" }, k.key_prefix),
          el("td", { class: "mono" }, k.allowed_models.join(", ") || "-"),
          el("td", { class: "mono" }, `${k.rpm_limit}/${k.tpm_limit}`),
          el("td", { class: "mono" }, `${fmtUSD(k.spent_micro_usd)} / ${fmtUSD(k.budget_micro_usd)}`),
          el("td", null, k.revoked_at ? el("span", { class: "badge badge-danger" }, "revoked") : el("span", { class: "badge badge-ok" }, "active")),
          el("td", null, revokeBtn)
        )
      );
    }
  };

  const form = el(
    "form",
    { class: "card row" },
    nameIn,
    modelsIn,
    rpmIn,
    tpmIn,
    budgetIn,
    expIn,
    el("button", { type: "submit", class: "primary" }, "Mint key")
  );
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const res = await apiFetch<CreateKeyResponse>("/admin/api/keys", {
      method: "POST",
      body: JSON.stringify({
        name: nameIn.value.trim(),
        allowed_models: modelsIn.value.split(",").map((s) => s.trim()).filter(Boolean),
        rpm_limit: Number(rpmIn.value || 0),
        tpm_limit: Number(tpmIn.value || 0),
        budget_micro_usd: Math.round(Number(budgetIn.value || 0) * 1_000_000),
        expires_in: expIn.value.trim() || undefined
      })
    });
    clear(mintedBanner);
    const copyBtn = el("button", { type: "button" }, "Copy key");
    copyBtn.addEventListener("click", () => {
      void navigator.clipboard.writeText(res.key);
      copyBtn.textContent = "Copied";
    });
    mintedBanner.appendChild(
      el(
        "div",
        { class: "banner stack" },
        el("strong", null, "Copy this API key now — it will never be shown again."),
        el("div", { class: "row" }, el("code", { class: "mono" }, res.key), copyBtn)
      )
    );
    nameIn.value = "";
    await load();
  });

  clear(root);
  root.appendChild(
    el(
      "div",
      { class: "stack" },
      el("h1", null, "Virtual Keys"),
      form,
      mintedBanner,
      el(
        "div",
        { class: "table-wrap" },
        el("table", null, el("thead", null, el("tr", null, el("th", null, "Name"), el("th", null, "Prefix"), el("th", null, "Models"), el("th", null, "RPM/TPM"), el("th", null, "Spend/Budget"), el("th", null, "State"), el("th", null, "Action"))), tbody)
      )
    )
  );
  await load();
  return () => {};
}

export async function renderSpend(root: HTMLElement): Promise<Cleanup> {
  const bySel = el("select", { "aria-label": "Group by" }, el("option", { value: "model" }, "By Model"), el("option", { value: "key" }, "By Key"));
  const winSel = el("select", { "aria-label": "Window" }, el("option", { value: "1h" }, "1h"), el("option", { value: "24h", selected: true }, "24h"), el("option", { value: "168h" }, "7d"));
  const tbody = el("tbody");

  const load = async () => {
    const data = await apiFetch<{ items: SpendItem[] }>(`/admin/api/spend?by=${bySel.value}&window=${winSel.value}`);
    clear(tbody);
    for (const it of data.items) {
      tbody.appendChild(
        el(
          "tr",
          null,
          el("td", null, it.label),
          el("td", { class: "mono" }, String(it.requests)),
          el("td", { class: "mono" }, String(it.prompt_tokens)),
          el("td", { class: "mono" }, String(it.completion_tokens)),
          el("td", { class: "mono" }, fmtUSD(it.spend_micro_usd))
        )
      );
    }
  };
  bySel.addEventListener("change", () => void load());
  winSel.addEventListener("change", () => void load());
  clear(root);
  root.appendChild(
    el(
      "div",
      { class: "stack" },
      el("div", { class: "header-row" }, el("h1", null, "Spend"), el("div", { class: "row" }, bySel, winSel)),
      el("div", { class: "table-wrap" }, el("table", null, el("thead", null, el("tr", null, el("th", null, "Group"), el("th", null, "Requests"), el("th", null, "Prompt"), el("th", null, "Completion"), el("th", null, "Spend"))), tbody))
    )
  );
  await load();
  return () => {};
}

export async function renderProviders(root: HTMLElement): Promise<Cleanup> {
  const data = await apiFetch<ProvidersResponse>("/admin/api/providers");
  clear(root);
  const cards = el("div", { class: "grid" });
  for (const b of data.breakers) {
    const stateTxt = b.state === 0 ? "closed" : b.state === 1 ? "open" : "half-open";
    const badgeCls = b.state === 0 ? "badge badge-ok" : b.state === 1 ? "badge badge-danger" : "badge badge-warn";
    cards.appendChild(
      el(
        "div",
        { class: "card stack" },
        el("div", { class: "header-row" }, el("strong", null, b.name), el("span", { class: badgeCls }, stateTxt)),
        el("div", { class: "mono" }, `Success/Fail: ${b.successes}/${b.failures}`),
        el("div", { class: "mono" }, `Trips: ${b.trips}`)
      )
    );
  }
  root.appendChild(
    el(
      "div",
      { class: "stack" },
      el("div", { class: "header-row" }, el("h1", null, "Providers"), el("span", { class: "badge" }, `Reload v${data.reload.version} (${data.reload.hash.slice(0, 8) || "init"})`)),
      data.chaos_enabled ? el("div", { class: "banner" }, `Chaos mode enabled (${data.chaos_rules.length} active rules)`) : null,
      cards
    )
  );
  return () => {};
}

export async function renderLive(root: HTMLElement): Promise<Cleanup> {
  let paused = false;
  const ctrl = new AbortController();
  const tbody = el("tbody", { "aria-live": "polite" });
  const pauseBtn = el("button", { type: "button" }, "Pause");
  pauseBtn.addEventListener("click", () => {
    paused = !paused;
    pauseBtn.textContent = paused ? "Resume" : "Pause";
  });

  clear(root);
  root.appendChild(
    el(
      "div",
      { class: "stack" },
      el("div", { class: "header-row" }, el("h1", null, "Live Traces"), pauseBtn),
      el("div", { class: "table-wrap" }, el("table", null, el("thead", null, el("tr", null, el("th", null, "Time"), el("th", null, "Request ID"), el("th", null, "Model"), el("th", null, "Provider"), el("th", null, "Status"), el("th", null, "Cache"), el("th", null, "Duration"))), tbody))
    )
  );

  void (async () => {
    try {
      const resp = await fetch("/admin/api/live", {
        signal: ctrl.signal,
        headers: { Authorization: `Bearer ${getToken()}` }
      });
      if (!resp.ok || !resp.body) return;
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
          if (!line.startsWith("data:") || paused) continue;
          try {
            const ev = JSON.parse(line.slice(5).trim()) as TraceEvent;
            const tr = el(
              "tr",
              null,
              el("td", { class: "mono" }, new Date(ev.ts).toLocaleTimeString()),
              el("td", { class: "mono" }, ev.request_id),
              el("td", null, ev.model),
              el("td", null, ev.provider),
              el("td", { class: "mono" }, String(ev.status)),
              el("td", { class: "mono" }, ev.cache),
              el("td", { class: "mono" }, `${ev.duration_ms}ms`)
            );
            tbody.insertBefore(tr, tbody.firstChild);
            while (tbody.children.length > 200 && tbody.lastChild) {
              tbody.removeChild(tbody.lastChild);
            }
          } catch {
            // Ignore malformed SSE lines.
          }
        }
      }
    } catch {
      // Aborted on navigation.
    }
  })();

  return () => ctrl.abort();
}

export async function renderPlayground(root: HTMLElement): Promise<Cleanup> {
  let ctrl: AbortController | null = null;
  let defaultModel = "gpt-4o";
  let defaultPrompt = "Hello from Tachyon Playground!";
  const replayRaw = sessionStorage.getItem("tachyon_replay");
  if (replayRaw) {
    sessionStorage.removeItem("tachyon_replay");
    try {
      const parsed = JSON.parse(replayRaw) as { model?: string; prompt?: string };
      if (parsed.model) defaultModel = parsed.model;
      if (parsed.prompt) defaultPrompt = parsed.prompt;
    } catch {
      // ignore malformed replay state
    }
  }
  const keyIn = el("input", { type: "password", placeholder: "Virtual API key (tch-live-...)", style: "flex:1;min-width:240px" });
  const modelIn = el("input", { placeholder: "Model alias", value: defaultModel });
  const promptIn = el("textarea", { placeholder: "Enter prompt..." }, defaultPrompt);
  const outPre = el("pre", { class: "stream-out" });
  const metaRow = el("div", { class: "row muted mono" }, "Ready");
  const sendBtn = el("button", { type: "submit", class: "primary" }, "Send");

  const form = el(
    "form",
    { class: "card stack" },
    el("div", { class: "row" }, keyIn, modelIn, sendBtn),
    promptIn
  );
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    ctrl?.abort();
    ctrl = new AbortController();
    outPre.textContent = "";
    metaRow.textContent = "Streaming...";
    try {
      const meta = await runPlaygroundStream(
        keyIn.value.trim(),
        modelIn.value.trim(),
        promptIn.value,
        (delta) => {
          outPre.textContent = (outPre.textContent ?? "") + delta;
        },
        ctrl.signal
      );
      metaRow.textContent = `status=${meta.status} provider=${meta.provider} failovers=${meta.failovers} cache=${meta.cache} ttft=${meta.ttftMs}ms`;
    } catch (err) {
      metaRow.textContent = `Error: ${err instanceof Error ? err.message : String(err)}`;
    }
  });

  clear(root);
  root.appendChild(el("div", { class: "stack" }, el("h1", null, "Playground"), form, metaRow, outPre));
  return () => ctrl?.abort();
}

export async function renderChaos(root: HTMLElement): Promise<Cleanup> {
  const tbody = el("tbody");
  const provSel = el("select", { "aria-label": "Provider" });
  const modeSel = el(
    "select",
    { "aria-label": "Fault mode" },
    el("option", { value: "error_500" }, "error_500"),
    el("option", { value: "error_429" }, "error_429"),
    el("option", { value: "latency" }, "latency"),
    el("option", { value: "hang" }, "hang"),
    el("option", { value: "drop" }, "drop")
  );
  const pctIn = el("input", { type: "number", min: "1", max: "100", value: "100", style: "width:80px" });
  const durIn = el("input", { value: "2m", placeholder: "Duration", style: "width:90px" });

  const load = async () => {
    const data = await apiFetch<ProvidersResponse>("/admin/api/providers");
    clear(provSel);
    for (const b of data.breakers) {
      provSel.appendChild(el("option", { value: b.name }, b.name));
    }
    clear(tbody);
    for (const r of data.chaos_rules) {
      const stopBtn = el("button", { type: "button", class: "danger" }, "Stop");
      stopBtn.addEventListener("click", async () => {
        await apiFetch(`/admin/api/chaos/${encodeURIComponent(r.id)}`, { method: "DELETE" });
        await load();
      });
      tbody.appendChild(
        el(
          "tr",
          null,
          el("td", { class: "mono" }, r.id),
          el("td", null, r.provider),
          el("td", { class: "mono" }, r.mode),
          el("td", { class: "mono" }, `${r.percent}%`),
          el("td", { class: "mono" }, new Date(r.expires_at).toLocaleTimeString()),
          el("td", null, stopBtn)
        )
      );
    }
  };

  const form = el(
    "form",
    { class: "card row" },
    provSel,
    modeSel,
    pctIn,
    durIn,
    el("button", { type: "submit", class: "primary" }, "Inject fault")
  );
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    await apiFetch<ChaosRule>("/admin/api/chaos", {
      method: "POST",
      body: JSON.stringify({
        provider: provSel.value,
        mode: modeSel.value,
        percent: Number(pctIn.value || 100),
        duration: durIn.value.trim() || "2m"
      })
    });
    await load();
  });

  clear(root);
  root.appendChild(
    el(
      "div",
      { class: "stack" },
      el("h1", null, "Chaos Simulator"),
      form,
      el("div", { class: "table-wrap" }, el("table", null, el("thead", null, el("tr", null, el("th", null, "ID"), el("th", null, "Provider"), el("th", null, "Mode"), el("th", null, "Percent"), el("th", null, "Expires"), el("th", null, "Action"))), tbody))
    )
  );
  await load();
  return () => {};
}
