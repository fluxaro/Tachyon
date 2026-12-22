//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/fluxaro/tachyon/internal/admin"
	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/gateway"
	"github.com/fluxaro/tachyon/internal/store"
)

func startPG(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	ctr, err := postgres.Run(ctx,
		"pgvector/pgvector:pg16",
		postgres.WithDatabase("tachyon"),
		postgres.WithUsername("tachyon"),
		postgres.WithPassword("tachyon"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(90*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(ctr) })
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	return dsn
}

func TestAdminEndpointsAndKeyLifecycleIntegration(t *testing.T) {
	ctx := context.Background()
	dsn := startPG(t)

	pool, err := store.NewPool(ctx, dsn, store.PoolOptions{})
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, store.Migrate(ctx, pool, "up"))

	pg := store.NewPGStore(pool)
	authenticator := auth.NewAuthenticator(pg, auth.Options{})

	h := admin.NewHandler(admin.Deps{
		Enabled:        true,
		BootstrapToken: "admin-tok-int",
		Keys:           pg,
		AuthCache:      authenticator,
		Stats:          pg,
		Breakers:       nil,
	})

	doAdmin := func(method, path, body string) *httptest.ResponseRecorder {
		var r *bytes.Buffer
		if body != "" {
			r = bytes.NewBufferString(body)
		} else {
			r = &bytes.Buffer{}
		}
		req := httptest.NewRequestWithContext(ctx, method, path, r)
		req.Header.Set("Authorization", "Bearer admin-tok-int")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	// 1. Create virtual key -> plaintext returned once.
	rrCreate := doAdmin(http.MethodPost, "/admin/api/keys", `{"name":"ci-key","allowed_models":["gpt-4o"],"rpm_limit":10,"budget_micro_usd":500000,"expires_in":"1h"}`)
	require.Equal(t, http.StatusCreated, rrCreate.Code)

	var created struct {
		Key    string `json:"key"`
		Record struct {
			ID string `json:"id"`
		} `json:"record"`
	}
	require.NoError(t, json.Unmarshal(rrCreate.Body.Bytes(), &created))
	require.NotEmpty(t, created.Key)
	require.NotEmpty(t, created.Record.ID)

	// List keys must NOT contain the plaintext key.
	rrListKeys := doAdmin(http.MethodGet, "/admin/api/keys", "")
	require.Equal(t, http.StatusOK, rrListKeys.Code)
	assert.NotContains(t, rrListKeys.Body.String(), created.Key)
	assert.NotContains(t, rrListKeys.Body.String(), "admin-tok-int")

	// 2. Use key against gateway.Server -> 200 OK.
	p1 := &stubProv{name: "p1"}
	gw := gateway.NewServer(gateway.Deps{
		Router: &chaosTestRouter{targets: []gateway.Target{{Provider: p1, UpstreamModel: "m1"}}},
		Models: []string{"gpt-4o"},
		Auth:   authenticator,
	}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	callGW := func() *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions",
			bytes.NewBufferString(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer "+created.Key)
		rr := httptest.NewRecorder()
		gw.Handler().ServeHTTP(rr, req)
		return rr
	}
	require.Equal(t, http.StatusOK, callGW().Code)

	// 3. Patch key limits, then revoke -> auth cache invalidated -> immediate 401!
	rrPatch := doAdmin(http.MethodPatch, "/admin/api/keys/"+created.Record.ID, `{"rpm_limit":20}`)
	require.Equal(t, http.StatusOK, rrPatch.Code)

	rrRevoke := doAdmin(http.MethodPost, "/admin/api/keys/"+created.Record.ID+"/revoke", "")
	require.Equal(t, http.StatusOK, rrRevoke.Code)
	assert.Equal(t, http.StatusUnauthorized, callGW().Code)

	// 4. Seed request_logs and test overview, latency, requests pagination, spend.
	now := time.Now().UTC()
	require.NoError(t, pg.WriteLogBatch(ctx, []store.RequestLogRow{
		{TS: now.Add(-2 * time.Minute), RequestID: "req_1", KeyID: created.Record.ID, Model: "gpt-4o", Provider: "p1", UpstreamModel: "m1", Status: 200, Cache: "none", TTFTMs: 20, DurationMs: 100, PromptTokens: 10, CompletionTokens: 5, CostMicroUSD: 150, Kind: "primary"},
		{TS: now.Add(-1 * time.Minute), RequestID: "req_2", KeyID: created.Record.ID, Model: "gpt-4o", Provider: "p1", UpstreamModel: "m1", Status: 200, Cache: "l1", TTFTMs: 5, DurationMs: 10, PromptTokens: 10, CompletionTokens: 5, CostMicroUSD: 0, Kind: "primary"},
		{TS: now.Add(-30 * time.Second), RequestID: "req_3", KeyID: created.Record.ID, Model: "gpt-4o", Provider: "p1", UpstreamModel: "m1", Status: 500, Cache: "none", Failovers: 1, TTFTMs: 0, DurationMs: 200, CostMicroUSD: 0, Error: "err", Kind: "primary"},
	}))

	rrOverview := doAdmin(http.MethodGet, "/admin/api/overview", "")
	require.Equal(t, http.StatusOK, rrOverview.Code)
	assert.Contains(t, rrOverview.Body.String(), `"requests":3`)

	rrLat := doAdmin(http.MethodGet, "/admin/api/latency?window=1h&bucket=1m", "")
	require.Equal(t, http.StatusOK, rrLat.Code)
	assert.Contains(t, rrLat.Body.String(), `"duration_p95_ms"`)

	// Keyset pagination: limit=2 then before=next_before
	rrPage1 := doAdmin(http.MethodGet, "/admin/api/requests?limit=2", "")
	require.Equal(t, http.StatusOK, rrPage1.Code)
	var page1 struct {
		Requests   []store.AdminRequestLog `json:"requests"`
		NextBefore int64                   `json:"next_before"`
	}
	require.NoError(t, json.Unmarshal(rrPage1.Body.Bytes(), &page1))
	require.Len(t, page1.Requests, 2)
	require.Greater(t, page1.NextBefore, int64(0))

	rrPage2 := doAdmin(http.MethodGet, fmt.Sprintf("/admin/api/requests?limit=2&before=%d", page1.NextBefore), "")
	require.Equal(t, http.StatusOK, rrPage2.Code)
	var page2 struct {
		Requests []store.AdminRequestLog `json:"requests"`
	}
	require.NoError(t, json.Unmarshal(rrPage2.Body.Bytes(), &page2))
	require.Len(t, page2.Requests, 1)
	assert.Equal(t, "req_1", page2.Requests[0].RequestID)

	rrByID := doAdmin(http.MethodGet, "/admin/api/requests/req_2", "")
	require.Equal(t, http.StatusOK, rrByID.Code)
	assert.Contains(t, rrByID.Body.String(), `"req_2"`)

	rrSpend := doAdmin(http.MethodGet, "/admin/api/spend?by=key&window=24h", "")
	require.Equal(t, http.StatusOK, rrSpend.Code)
	assert.Contains(t, rrSpend.Body.String(), `"spend_micro_usd":150`)
}
