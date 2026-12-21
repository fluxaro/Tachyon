package admin

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
)

// Deps holds dependencies required by the admin API Handler.
type Deps struct {
	Enabled         bool
	BootstrapToken  string
	ChaosEnabled    bool
	RateLimitPerMin int
	Logger          *slog.Logger
	Clock           func() time.Time
	Keys            KeyStore
	AuthCache       AuthInvalidator
	Stats           StatsStore
	Breakers        BreakerSnapshotter
	Config          ConfigSource
	Live            *LiveHub
	Chaos           *ChaosRegistry
	Teams           TeamStore
	Templates       TemplateStore
	OIDC            config.OIDCConfig
}

// Handler serves the /admin/api/* HTTP endpoints.
type Handler struct {
	deps    Deps
	clock   func() time.Time
	handler http.Handler
}

// NewHandler constructs an admin API Handler. When deps.Enabled is false, all
// routes return 404 Not Found.
func NewHandler(deps Deps) *Handler {
	clock := deps.Clock
	if clock == nil {
		clock = time.Now
	}

	h := &Handler{
		deps:  deps,
		clock: clock,
	}

	if !deps.Enabled {
		h.handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusNotFound, "invalid_request_error", "admin_disabled", "admin API is disabled")
		})
		return h
	}

	oidc := NewOIDCHandler(deps.OIDC, clock)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/api/auth/oidc/login", oidc.handleLogin)
	mux.HandleFunc("GET /admin/api/auth/oidc/callback", oidc.handleCallback)
	mux.HandleFunc("POST /admin/api/auth/logout", oidc.handleLogout)
	mux.HandleFunc("GET /admin/api/teams", h.handleListTeams)
	mux.HandleFunc("POST /admin/api/teams", h.handleCreateTeam)
	mux.HandleFunc("GET /admin/api/templates", h.handleListTemplates)
	mux.HandleFunc("POST /admin/api/templates", h.handleCreateTemplate)
	mux.HandleFunc("GET /admin/api/overview", h.handleOverview)
	mux.HandleFunc("GET /admin/api/latency", h.handleLatency)
	mux.HandleFunc("GET /admin/api/requests", h.handleListRequests)
	mux.HandleFunc("GET /admin/api/requests/{request_id}", h.handleGetRequest)
	mux.HandleFunc("GET /admin/api/keys", h.handleListKeys)
	mux.HandleFunc("POST /admin/api/keys", h.handleCreateKey)
	mux.HandleFunc("POST /admin/api/keys/{id}/revoke", h.handleRevokeKey)
	mux.HandleFunc("PATCH /admin/api/keys/{id}", h.handlePatchKey)
	mux.HandleFunc("GET /admin/api/spend", h.handleSpend)
	mux.HandleFunc("GET /admin/api/providers", h.handleProviders)
	mux.HandleFunc("GET /admin/api/live", h.handleLive)
	mux.HandleFunc("POST /admin/api/chaos", h.handleCreateChaos)
	mux.HandleFunc("DELETE /admin/api/chaos/{id}", h.handleDeleteChaos)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "not_found", "unknown admin endpoint")
	})

	rl := newIPRateLimiter(clock, deps.RateLimitPerMin)
	h.handler = authMiddleware(deps.BootstrapToken, oidc, rl, deps.Logger)(mux)
	return h
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.handler.ServeHTTP(w, r)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, errType, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    errType,
			"code":    code,
		},
	})
}
