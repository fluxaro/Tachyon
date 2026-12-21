package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// RequestLogRow represents a single row to be inserted into request_logs
// alongside any virtual-key spend delta to apply to virtual_keys.
type RequestLogRow struct {
	TS               time.Time
	RequestID        string
	KeyID            string
	Model            string
	Provider         string
	UpstreamModel    string
	Status           int
	Cache            string
	Failovers        int
	TTFTMs           int
	DurationMs       int
	PromptTokens     int
	CompletionTokens int
	CostMicroUSD     int64
	SpendMicroUSD    int64
	Error            string
	Kind             string
	OutputChars      int
	PrimaryProvider  string
	PrimaryModel     string
	AuditPrompt      []byte
	AuditResponse    []byte
}

var requestLogColumns = []string{
	"ts",
	"request_id",
	"key_id",
	"model",
	"provider",
	"upstream_model",
	"status",
	"cache",
	"failovers",
	"ttft_ms",
	"duration_ms",
	"prompt_tokens",
	"completion_tokens",
	"cost_micro_usd",
	"error",
	"kind",
	"output_chars",
	"primary_provider",
	"primary_model",
	"audit_prompt",
	"audit_response",
}

// WriteLogBatch inserts rows into request_logs via pgx.CopyFrom and aggregates
// per-key SpendMicroUSD into virtual_keys in a single transaction.
func (s *PGStore) WriteLogBatch(ctx context.Context, rows []RequestLogRow) error {
	if len(rows) == 0 {
		return nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: begin log batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	copyRows := make([][]any, len(rows))
	spendByKey := make(map[string]int64)
	for i, r := range rows {
		var keyID any
		if r.KeyID != "" {
			keyID = r.KeyID
		}
		cacheVal := r.Cache
		if cacheVal == "" {
			cacheVal = "none"
		}
		ts := r.TS
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		kindVal := r.Kind
		if kindVal == "" {
			kindVal = "primary"
		}
		var auditPrompt, auditResp any
		if len(r.AuditPrompt) > 0 {
			auditPrompt = string(r.AuditPrompt)
		}
		if len(r.AuditResponse) > 0 {
			auditResp = string(r.AuditResponse)
		}
		copyRows[i] = []any{
			ts,
			r.RequestID,
			keyID,
			r.Model,
			r.Provider,
			r.UpstreamModel,
			r.Status,
			cacheVal,
			r.Failovers,
			r.TTFTMs,
			r.DurationMs,
			r.PromptTokens,
			r.CompletionTokens,
			r.CostMicroUSD,
			r.Error,
			kindVal,
			r.OutputChars,
			r.PrimaryProvider,
			r.PrimaryModel,
			auditPrompt,
			auditResp,
		}
		if r.KeyID != "" && r.SpendMicroUSD != 0 {
			spendByKey[r.KeyID] += r.SpendMicroUSD
		}
	}

	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"request_logs"}, requestLogColumns, pgx.CopyFromRows(copyRows)); err != nil {
		return fmt.Errorf("store: copy request_logs: %w", err)
	}

	if len(spendByKey) > 0 {
		if err := applyAggregatedSpend(ctx, tx, spendByKey); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: commit log batch tx: %w", err)
	}
	return nil
}

func applyAggregatedSpend(ctx context.Context, tx pgx.Tx, spendByKey map[string]int64) error {
	var b strings.Builder
	b.WriteString("UPDATE virtual_keys AS vk SET spent_micro_usd = vk.spent_micro_usd + v.spend FROM (VALUES ")

	args := make([]any, 0, len(spendByKey)*2)
	i := 0
	for keyID, spend := range spendByKey {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "($%d::uuid, $%d::bigint)", i*2+1, i*2+2)
		args = append(args, keyID, spend)
		i++
	}
	b.WriteString(") AS v(id, spend) WHERE vk.id = v.id")

	if _, err := tx.Exec(ctx, b.String(), args...); err != nil {
		return fmt.Errorf("store: batch update spend: %w", err)
	}
	return nil
}
