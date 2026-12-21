import { apiFetch, clearToken, setAuthHandlers, setToken, type ProvidersResponse } from "./api";
import { clear, el } from "./dom";
import {
  renderChaos,
  renderKeys,
  renderLatency,
  renderLive,
  renderOverview,
  renderPlayground,
  renderProviders,
  renderRequests,
  renderSpend,
  type Cleanup
} from "./pages";

const appEl = document.getElementById("app");
if (!appEl) throw new Error("missing #app root");
const app: HTMLElement = appEl;

const toastWrap = el("div", { class: "toast-wrap", "aria-live": "assertive" });
document.body.appendChild(toastWrap);

function showToast(msg: string): void {
  const node = el("div", { class: "toast" }, msg);
  toastWrap.appendChild(node);
  window.setTimeout(() => node.remove(), 4500);
}

let activeCleanup: Cleanup = () => {};
let chaosVisible = false;

interface RouteDef {
  hash: string;
  label: string;
  render: (root: HTMLElement) => Promise<Cleanup>;
}

const baseRoutes: RouteDef[] = [
  { hash: "#/overview", label: "Overview", render: renderOverview },
  { hash: "#/requests", label: "Requests", render: renderRequests },
  { hash: "#/latency", label: "Latency", render: renderLatency },
  { hash: "#/keys", label: "Keys", render: renderKeys },
  { hash: "#/spend", label: "Spend", render: renderSpend },
  { hash: "#/providers", label: "Providers", render: renderProviders },
  { hash: "#/live", label: "Live", render: renderLive },
  { hash: "#/playground", label: "Playground", render: renderPlayground }
];

function renderLogin(): void {
  activeCleanup();
  activeCleanup = () => {};
  clear(app);

  const tokIn = el("input", { type: "password", placeholder: "Admin bootstrap token", required: true });
  const errEl = el("div", { class: "muted" });
  const ssoLink = el("a", { href: "/admin/api/auth/oidc/login", class: "btn" }, "Sign in with SSO (OIDC)");
  const form = el(
    "form",
    { class: "card stack login-box" },
    el("h1", null, "Tachyon Admin"),
    el("p", { class: "muted" }, "Enter admin bootstrap token or sign in with OIDC."),
    tokIn,
    errEl,
    el("div", { class: "row" }, el("button", { type: "submit", class: "primary" }, "Sign in"), ssoLink)
  );
  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    setToken(tokIn.value.trim());
    try {
      const prov = await apiFetch<ProvidersResponse>("/admin/api/providers");
      chaosVisible = prov.chaos_enabled;
      if (!window.location.hash) window.location.hash = "#/overview";
      await renderShell();
    } catch (err) {
      clearToken();
      errEl.textContent = err instanceof Error ? err.message : "Authentication failed";
    }
  });
  app.appendChild(form);
}

async function renderShell(): Promise<void> {
  try {
    const prov = await apiFetch<ProvidersResponse>("/admin/api/providers");
    chaosVisible = prov.chaos_enabled;
  } catch {
    renderLogin();
    return;
  }

  const routes = chaosVisible
    ? [...baseRoutes, { hash: "#/chaos", label: "Chaos", render: renderChaos }]
    : baseRoutes;

  const currentHash = window.location.hash || "#/overview";
  const matched = routes.find((r) => r.hash === currentHash) ?? routes[0];
  if (!matched) return;

  const nav = el(
    "nav",
    { class: "nav", "aria-label": "Admin navigation" },
    ...routes.map((r) =>
      el("a", { href: r.hash, "aria-current": r.hash === matched.hash ? "page" : undefined }, r.label)
    )
  );

  const logoutBtn = el("button", { type: "button" }, "Sign out");
  logoutBtn.addEventListener("click", () => {
    clearToken();
    void fetch("/admin/api/auth/logout", { method: "POST" }).finally(() => renderLogin());
  });

  const main = el("main", { class: "main" }, el("div", { class: "muted" }, "Loading..."));
  clear(app);
  app.appendChild(
    el(
      "div",
      { class: "layout" },
      el("aside", { class: "sidebar" }, el("div", { class: "brand" }, "Tachyon"), nav, logoutBtn),
      main
    )
  );

  activeCleanup();
  try {
    activeCleanup = await matched.render(main);
  } catch (err) {
    main.textContent = `Failed to load page: ${err instanceof Error ? err.message : String(err)}`;
  }
}

setAuthHandlers(renderLogin, showToast);
window.addEventListener("hashchange", () => void renderShell());
void renderShell();
