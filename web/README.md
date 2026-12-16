# Tachyon Admin UI

Vanilla TypeScript + Vite dashboard embedded into the Tachyon binary from `web/dist`.

## Commands

```bash
npm ci
npm run typecheck
npm run build
npm run smoke
```

## Manual Test Checklist

1. **Auth**: Open `/admin/`, verify login prompt stores token in `sessionStorage` only (never `localStorage`), and a 401 response clears the token and returns to login.
2. **Overview & Spend**: Verify 5m/1h/24h cards populate and Spend switches cleanly between `By Model` and `By Key`.
3. **Requests & Drawer**: Filter by model/status, paginate with `Next page`, click a row to open the detail drawer.
4. **Latency**: Switch `window` and `bucket` and verify both Duration and TTFT SVG charts render p50/p95/p99 lines.
5. **Keys**: Mint a key, verify plaintext is shown once with a working Copy button, then revoke it and confirm state updates.
6. **Providers & Chaos**: Verify breaker badges and reload version; when `admin.chaos_enabled: true`, verify Chaos nav tab appears, inject `error_500` on a primary provider, and confirm failover in Playground (`X-Tachyon-Failovers: 1`).
7. **Live**: Open Live Traces, send requests in Playground, verify real-time rows appear and Pause/Resume works.
