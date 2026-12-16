package admin

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
)

// StatsStore is the consumer-side query interface for overview, latency,
// request logs, and spend breakdowns.
type StatsStore interface {
	OverviewStats(ctx context.Context, now time.Time) ([]store.OverviewWindow, error)
	LatencySeries(ctx context.Context, window, bucket time.Duration, now time.Time) ([]store.LatencyPoint, error)
	ListRequests(ctx context.Context, f store.RequestFilter) ([]store.AdminRequestLog, error)
	GetRequestByID(ctx context.Context, requestID string) ([]store.AdminRequestLog, error)
	SpendBreakdown(ctx context.Context, by string, window time.Duration, now time.Time) ([]store.SpendBreakdownRow, error)
}

// BreakerSnapshotter provides circuit breaker state snapshots.
type BreakerSnapshotter interface {
	Snapshots() []router.BreakerSnapshot
}

// ConfigSource provides the active redacted config and reload version.
type ConfigSource interface {
	RedactedConfig() *config.Config
	ReloadVersion() (version int64, hash string)
}

func (h *Handler) handleOverview(w http.ResponseWriter, r *http.Request) {
	if h.deps.Stats == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "stats store not configured")
		return
	}
	windows, err := h.deps.Stats.OverviewStats(r.Context(), h.clock())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "overview_failed", "failed to query overview")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"windows": windows})
}

func (h *Handler) handleLatency(w http.ResponseWriter, r *http.Request) {
	if h.deps.Stats == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "stats store not configured")
		return
	}
	q := r.URL.Query()
	winStr := q.Get("window")
	if winStr == "" {
		winStr = "1h"
	}
	window, err := time.ParseDuration(winStr)
	if err != nil || window < time.Minute || window > 7*24*time.Hour {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_window", "window must be between 1m and 168h")
		return
	}

	bktStr := q.Get("bucket")
	if bktStr == "" {
		bktStr = "1m"
	}
	bucket, err := time.ParseDuration(bktStr)
	if err != nil || bucket < 10*time.Second || bucket > 24*time.Hour {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_bucket", "bucket must be between 10s and 24h")
		return
	}

	series, err := h.deps.Stats.LatencySeries(r.Context(), window, bucket, h.clock())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "latency_failed", "failed to query latency")
		return
	}
	if series == nil {
		series = []store.LatencyPoint{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"window": winStr,
		"bucket": bktStr,
		"series": series,
	})
}

func (h *Handler) handleListRequests(w http.ResponseWriter, r *http.Request) {
	if h.deps.Stats == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "stats store not configured")
		return
	}
	q := r.URL.Query()
	var filter store.RequestFilter

	if limStr := q.Get("limit"); limStr != "" {
		lim, err := strconv.Atoi(limStr)
		if err != nil || lim <= 0 || lim > 200 {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_limit", "limit must be between 1 and 200")
			return
		}
		filter.Limit = lim
	} else {
		filter.Limit = 50
	}

	if befStr := q.Get("before"); befStr != "" {
		bef, err := strconv.ParseInt(befStr, 10, 64)
		if err != nil || bef <= 0 {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_before", "before must be a positive integer id")
			return
		}
		filter.BeforeID = bef
	}

	filter.Model = strings.TrimSpace(q.Get("model"))

	if stStr := q.Get("status"); stStr != "" {
		st, err := strconv.Atoi(stStr)
		if err != nil || st < 100 || st > 599 {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_status", "status must be a valid HTTP status code")
			return
		}
		filter.Status = st
	}

	rows, err := h.deps.Stats.ListRequests(r.Context(), filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "list_requests_failed", "failed to list requests")
		return
	}
	if rows == nil {
		rows = []store.AdminRequestLog{}
	}

	var nextBefore int64
	if len(rows) == filter.Limit {
		nextBefore = rows[len(rows)-1].ID
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"requests":    rows,
		"next_before": nextBefore,
	})
}

func (h *Handler) handleGetRequest(w http.ResponseWriter, r *http.Request) {
	if h.deps.Stats == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "stats store not configured")
		return
	}
	reqID := strings.TrimSpace(r.PathValue("request_id"))
	if reqID == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request_id", "request_id is required")
		return
	}
	rows, err := h.deps.Stats.GetRequestByID(r.Context(), reqID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "invalid_request_error", "not_found", "request not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "server_error", "get_request_failed", "failed to fetch request")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": rows})
}

func (h *Handler) handleSpend(w http.ResponseWriter, r *http.Request) {
	if h.deps.Stats == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "stats store not configured")
		return
	}
	q := r.URL.Query()
	by := q.Get("by")
	if by == "" {
		by = "model"
	}
	if by != "key" && by != "model" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_by", "by must be key or model")
		return
	}

	winStr := q.Get("window")
	if winStr == "" {
		winStr = "24h"
	}
	window, err := time.ParseDuration(winStr)
	if err != nil || window < time.Minute || window > 30*24*time.Hour {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_window", "window must be between 1m and 720h")
		return
	}

	rows, err := h.deps.Stats.SpendBreakdown(r.Context(), by, window, h.clock())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "spend_failed", "failed to query spend breakdown")
		return
	}
	if rows == nil {
		rows = []store.SpendBreakdownRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"by":     by,
		"window": winStr,
		"items":  rows,
	})
}

func (h *Handler) handleProviders(w http.ResponseWriter, _ *http.Request) {
	var snapshots []router.BreakerSnapshot
	if h.deps.Breakers != nil {
		snapshots = h.deps.Breakers.Snapshots()
	}
	if snapshots == nil {
		snapshots = []router.BreakerSnapshot{}
	}

	var redCfg *config.Config
	var ver int64
	var hash string
	if h.deps.Config != nil {
		if cfg := h.deps.Config.RedactedConfig(); cfg != nil {
			redCfg = cfg.Redacted()
		}
		ver, hash = h.deps.Config.ReloadVersion()
	}

	var rules []ChaosRule
	if h.deps.ChaosEnabled && h.deps.Chaos != nil {
		rules = h.deps.Chaos.ActiveRules()
	}
	if rules == nil {
		rules = []ChaosRule{}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"breakers":      snapshots,
		"config":        redCfg,
		"reload":        map[string]any{"version": ver, "hash": hash},
		"chaos_enabled": h.deps.ChaosEnabled,
		"chaos_rules":   rules,
	})
}
