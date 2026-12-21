package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// OverviewWindow holds aggregated metrics over a single time window.
type OverviewWindow struct {
	Window           string  `json:"window"`
	Requests         int64   `json:"requests"`
	ErrorCount       int64   `json:"error_count"`
	ErrorRate        float64 `json:"error_rate"`
	CacheHits        int64   `json:"cache_hits"`
	CacheHitRate     float64 `json:"cache_hit_rate"`
	Failovers        int64   `json:"failovers"`
	SpendMicroUSD    int64   `json:"spend_micro_usd"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
}

// LatencyPoint represents one time bucket of duration and TTFT percentiles.
type LatencyPoint struct {
	Bucket      time.Time `json:"bucket"`
	Count       int64     `json:"count"`
	DurationP50 float64   `json:"duration_p50_ms"`
	DurationP95 float64   `json:"duration_p95_ms"`
	DurationP99 float64   `json:"duration_p99_ms"`
	TTFTP50     float64   `json:"ttft_p50_ms"`
	TTFTP95     float64   `json:"ttft_p95_ms"`
	TTFTP99     float64   `json:"ttft_p99_ms"`
}

// AdminRequestLog represents a single row from request_logs for admin queries.
type AdminRequestLog struct {
	ID               int64           `json:"id"`
	TS               time.Time       `json:"ts"`
	RequestID        string          `json:"request_id"`
	KeyID            string          `json:"key_id,omitempty"`
	Model            string          `json:"model"`
	Provider         string          `json:"provider"`
	UpstreamModel    string          `json:"upstream_model"`
	Status           int             `json:"status"`
	Cache            string          `json:"cache"`
	Failovers        int             `json:"failovers"`
	TTFTMs           int             `json:"ttft_ms"`
	DurationMs       int             `json:"duration_ms"`
	PromptTokens     int             `json:"prompt_tokens"`
	CompletionTokens int             `json:"completion_tokens"`
	CostMicroUSD     int64           `json:"cost_micro_usd"`
	Error            string          `json:"error,omitempty"`
	Kind             string          `json:"kind"`
	AuditPrompt      json.RawMessage `json:"audit_prompt,omitempty"`
	AuditResponse    json.RawMessage `json:"audit_response,omitempty"`
}

// RequestFilter configures keyset-paginated request log queries.
type RequestFilter struct {
	Limit    int
	BeforeID int64
	Model    string
	Status   int
}

// SpendBreakdownRow represents aggregated spend grouped by key or model.
type SpendBreakdownRow struct {
	GroupKey         string `json:"group_key"`
	Label            string `json:"label"`
	Requests         int64  `json:"requests"`
	SpendMicroUSD    int64  `json:"spend_micro_usd"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
}

// UpdateVirtualKeyPatch defines mutable virtual key fields for PATCH updates.
type UpdateVirtualKeyPatch struct {
	ID             string
	AllowedModels  *[]string
	RPMLimit       *int
	TPMLimit       *int
	BudgetMicroUSD *int64
	AuditEnabled   *bool
	ExpiresAt      *time.Time
	ClearExpiry    bool
}

// OverviewStats returns aggregated primary-request metrics for 5m, 1h, and 24h windows.
func (s *PGStore) OverviewStats(ctx context.Context, now time.Time) ([]OverviewWindow, error) {
	windows := []struct {
		label string
		dur   time.Duration
	}{
		{"5m", 5 * time.Minute},
		{"1h", time.Hour},
		{"24h", 24 * time.Hour},
	}

	out := make([]OverviewWindow, 0, len(windows))
	for _, w := range windows {
		since := now.UTC().Add(-w.dur)
		var row OverviewWindow
		row.Window = w.label
		err := s.pool.QueryRow(ctx, `
			SELECT
				COUNT(*)::bigint,
				COUNT(*) FILTER (WHERE status >= 400)::bigint,
				COUNT(*) FILTER (WHERE cache IN ('l1', 'l2'))::bigint,
				COALESCE(SUM(failovers), 0)::bigint,
				COALESCE(SUM(cost_micro_usd), 0)::bigint,
				COALESCE(SUM(prompt_tokens), 0)::bigint,
				COALESCE(SUM(completion_tokens), 0)::bigint
			FROM request_logs
			WHERE ts >= $1 AND kind = 'primary'
		`, since).Scan(
			&row.Requests,
			&row.ErrorCount,
			&row.CacheHits,
			&row.Failovers,
			&row.SpendMicroUSD,
			&row.PromptTokens,
			&row.CompletionTokens,
		)
		if err != nil {
			return nil, fmt.Errorf("store: overview stats (%s): %w", w.label, err)
		}
		if row.Requests > 0 {
			row.ErrorRate = float64(row.ErrorCount) / float64(row.Requests)
			row.CacheHitRate = float64(row.CacheHits) / float64(row.Requests)
		}
		out = append(out, row)
	}
	return out, nil
}

// LatencySeries returns bucketed p50/p95/p99 duration and TTFT series over window.
func (s *PGStore) LatencySeries(ctx context.Context, window, bucket time.Duration, now time.Time) ([]LatencyPoint, error) {
	since := now.UTC().Add(-window)
	bucketSecs := max(int64(bucket.Seconds()), 1)

	rows, err := s.pool.Query(ctx, `
		SELECT
			to_timestamp(floor(extract(epoch from ts) / $2) * $2) AT TIME ZONE 'UTC' AS b,
			COUNT(*)::bigint,
			COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY duration_ms), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms), 0),
			COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY duration_ms), 0),
			COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY ttft_ms), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY ttft_ms), 0),
			COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY ttft_ms), 0)
		FROM request_logs
		WHERE ts >= $1 AND kind = 'primary'
		GROUP BY b
		ORDER BY b ASC
	`, since, bucketSecs)
	if err != nil {
		return nil, fmt.Errorf("store: latency series: %w", err)
	}
	defer rows.Close()

	var out []LatencyPoint
	for rows.Next() {
		var pt LatencyPoint
		if err := rows.Scan(
			&pt.Bucket,
			&pt.Count,
			&pt.DurationP50,
			&pt.DurationP95,
			&pt.DurationP99,
			&pt.TTFTP50,
			&pt.TTFTP95,
			&pt.TTFTP99,
		); err != nil {
			return nil, fmt.Errorf("store: scan latency point: %w", err)
		}
		pt.Bucket = pt.Bucket.UTC()
		out = append(out, pt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate latency series: %w", err)
	}
	return out, nil
}

// ListRequests returns keyset-paginated request_logs rows ordered by id DESC.
func (s *PGStore) ListRequests(ctx context.Context, f RequestFilter) ([]AdminRequestLog, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	var conds []string
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if f.BeforeID > 0 {
		conds = append(conds, "id < "+addArg(f.BeforeID))
	}
	if f.Model != "" {
		conds = append(conds, "model = "+addArg(f.Model))
	}
	if f.Status > 0 {
		conds = append(conds, "status = "+addArg(f.Status))
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	limitPh := addArg(limit)

	query := fmt.Sprintf(`
		SELECT id, ts, request_id, COALESCE(key_id::text, ''), model, provider,
		       upstream_model, status, cache, failovers, ttft_ms, duration_ms,
		       prompt_tokens, completion_tokens, cost_micro_usd, error, kind,
		       audit_prompt, audit_response
		FROM request_logs
		%s
		ORDER BY id DESC
		LIMIT %s
	`, where, limitPh)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: list requests: %w", err)
	}
	defer rows.Close()

	return scanRequestLogRows(rows)
}

// GetRequestByID returns all request_logs rows (primary and shadow) matching requestID.
func (s *PGStore) GetRequestByID(ctx context.Context, requestID string) ([]AdminRequestLog, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, ts, request_id, COALESCE(key_id::text, ''), model, provider,
		       upstream_model, status, cache, failovers, ttft_ms, duration_ms,
		       prompt_tokens, completion_tokens, cost_micro_usd, error, kind,
		       audit_prompt, audit_response
		FROM request_logs
		WHERE request_id = $1
		ORDER BY id ASC
	`, requestID)
	if err != nil {
		return nil, fmt.Errorf("store: get request %q: %w", requestID, err)
	}
	defer rows.Close()

	out, err := scanRequestLogRows(rows)
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, ErrNotFound
	}
	return out, nil
}

func scanRequestLogRows(rows pgx.Rows) ([]AdminRequestLog, error) {
	var out []AdminRequestLog
	for rows.Next() {
		var r AdminRequestLog
		var ap, ar []byte
		if err := rows.Scan(
			&r.ID,
			&r.TS,
			&r.RequestID,
			&r.KeyID,
			&r.Model,
			&r.Provider,
			&r.UpstreamModel,
			&r.Status,
			&r.Cache,
			&r.Failovers,
			&r.TTFTMs,
			&r.DurationMs,
			&r.PromptTokens,
			&r.CompletionTokens,
			&r.CostMicroUSD,
			&r.Error,
			&r.Kind,
			&ap,
			&ar,
		); err != nil {
			return nil, fmt.Errorf("store: scan request_log: %w", err)
		}
		if len(ap) > 0 {
			r.AuditPrompt = json.RawMessage(ap)
		}
		if len(ar) > 0 {
			r.AuditResponse = json.RawMessage(ar)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate request_logs: %w", err)
	}
	return out, nil
}

// SpendBreakdown aggregates spend and tokens grouped by "key" or "model" over window.
func (s *PGStore) SpendBreakdown(ctx context.Context, by string, window time.Duration, now time.Time) ([]SpendBreakdownRow, error) {
	since := now.UTC().Add(-window)
	var query string
	switch by {
	case "key":
		query = `
			SELECT
				COALESCE(r.key_id::text, 'anonymous') AS group_key,
				COALESCE(vk.name, 'anonymous') AS label,
				COUNT(*)::bigint,
				COALESCE(SUM(r.cost_micro_usd), 0)::bigint,
				COALESCE(SUM(r.prompt_tokens), 0)::bigint,
				COALESCE(SUM(r.completion_tokens), 0)::bigint
			FROM request_logs r
			LEFT JOIN virtual_keys vk ON r.key_id = vk.id
			WHERE r.ts >= $1 AND r.kind = 'primary'
			GROUP BY group_key, label
			ORDER BY COALESCE(SUM(r.cost_micro_usd), 0) DESC
		`
	case "model":
		query = `
			SELECT
				model AS group_key,
				model AS label,
				COUNT(*)::bigint,
				COALESCE(SUM(cost_micro_usd), 0)::bigint,
				COALESCE(SUM(prompt_tokens), 0)::bigint,
				COALESCE(SUM(completion_tokens), 0)::bigint
			FROM request_logs
			WHERE ts >= $1 AND kind = 'primary'
			GROUP BY model
			ORDER BY COALESCE(SUM(cost_micro_usd), 0) DESC
		`
	default:
		return nil, fmt.Errorf("store: invalid spend breakdown grouping %q", by)
	}

	rows, err := s.pool.Query(ctx, query, since)
	if err != nil {
		return nil, fmt.Errorf("store: spend breakdown: %w", err)
	}
	defer rows.Close()

	var out []SpendBreakdownRow
	for rows.Next() {
		var r SpendBreakdownRow
		if err := rows.Scan(
			&r.GroupKey,
			&r.Label,
			&r.Requests,
			&r.SpendMicroUSD,
			&r.PromptTokens,
			&r.CompletionTokens,
		); err != nil {
			return nil, fmt.Errorf("store: scan spend breakdown: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate spend breakdown: %w", err)
	}
	return out, nil
}

// UpdateVirtualKey applies a partial update to an existing virtual key.
func (s *PGStore) UpdateVirtualKey(ctx context.Context, p UpdateVirtualKeyPatch) (*VirtualKey, error) {
	if p.ID == "" {
		return nil, fmt.Errorf("store: empty key id")
	}

	var sets []string
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if p.AllowedModels != nil {
		sets = append(sets, "allowed_models = "+addArg(*p.AllowedModels))
	}
	if p.RPMLimit != nil {
		sets = append(sets, "rpm_limit = "+addArg(*p.RPMLimit))
	}
	if p.TPMLimit != nil {
		sets = append(sets, "tpm_limit = "+addArg(*p.TPMLimit))
	}
	if p.BudgetMicroUSD != nil {
		sets = append(sets, "budget_micro_usd = "+addArg(*p.BudgetMicroUSD))
	}
	if p.AuditEnabled != nil {
		sets = append(sets, "audit_enabled = "+addArg(*p.AuditEnabled))
	}
	if p.ClearExpiry {
		sets = append(sets, "expires_at = NULL")
	} else if p.ExpiresAt != nil {
		sets = append(sets, "expires_at = "+addArg(*p.ExpiresAt))
	}

	if len(sets) == 0 {
		return nil, fmt.Errorf("store: no fields to update")
	}

	idPh := addArg(p.ID)
	query := fmt.Sprintf(`
		UPDATE virtual_keys
		SET %s
		WHERE id = %s::uuid
		RETURNING id::text, name, key_prefix, key_hash, allowed_models,
		          rpm_limit, tpm_limit, budget_micro_usd, spent_micro_usd,
		          system_prompt, cache_namespace, audit_enabled, expires_at, revoked_at, created_at, metadata
	`, strings.Join(sets, ", "), idPh)

	var k VirtualKey
	err := s.pool.QueryRow(ctx, query, args...).Scan(
		&k.ID, &k.Name, &k.KeyPrefix, &k.KeyHash, &k.AllowedModels,
		&k.RPMLimit, &k.TPMLimit, &k.BudgetMicroUSD, &k.SpentMicroUSD,
		&k.SystemPrompt, &k.CacheNamespace, &k.AuditEnabled, &k.ExpiresAt, &k.RevokedAt, &k.CreatedAt, &k.Metadata,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: update virtual key: %w", err)
	}
	return &k, nil
}
