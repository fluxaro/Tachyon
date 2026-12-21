// Package telemetry implements non-blocking request log buffering, batched
// Postgres persistence, and local JSONL spill/replay on failure.
package telemetry

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/fluxaro/tachyon/internal/store"
)

// Event represents a completed request telemetry record.
type Event struct {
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
	SpendMicroUSD    int64           `json:"spend_micro_usd"`
	Error            string          `json:"error,omitempty"`
	Kind             string          `json:"kind,omitempty"`
	OutputChars      int             `json:"output_chars,omitempty"`
	PrimaryProvider  string          `json:"primary_provider,omitempty"`
	PrimaryModel     string          `json:"primary_model,omitempty"`
	AuditPrompt      json.RawMessage `json:"audit_prompt,omitempty"`
	AuditResponse    json.RawMessage `json:"audit_response,omitempty"`
}

// BatchWriter persists batches of telemetry Events.
type BatchWriter interface {
	WriteBatch(ctx context.Context, events []Event) error
}

// PGWriter adapts *store.PGStore to BatchWriter.
type PGWriter struct {
	store *store.PGStore
}

// NewPGWriter wraps s as a BatchWriter.
func NewPGWriter(s *store.PGStore) *PGWriter {
	return &PGWriter{store: s}
}

// WriteBatch converts events to store.RequestLogRow and writes them via CopyFrom.
func (w *PGWriter) WriteBatch(ctx context.Context, events []Event) error {
	rows := make([]store.RequestLogRow, len(events))
	for i, e := range events {
		rows[i] = store.RequestLogRow{
			TS:               e.TS,
			RequestID:        e.RequestID,
			KeyID:            e.KeyID,
			Model:            e.Model,
			Provider:         e.Provider,
			UpstreamModel:    e.UpstreamModel,
			Status:           e.Status,
			Cache:            e.Cache,
			Failovers:        e.Failovers,
			TTFTMs:           e.TTFTMs,
			DurationMs:       e.DurationMs,
			PromptTokens:     e.PromptTokens,
			CompletionTokens: e.CompletionTokens,
			CostMicroUSD:     e.CostMicroUSD,
			SpendMicroUSD:    e.SpendMicroUSD,
			Error:            e.Error,
			Kind:             e.Kind,
			OutputChars:      e.OutputChars,
			PrimaryProvider:  e.PrimaryProvider,
			PrimaryModel:     e.PrimaryModel,
			AuditPrompt:      e.AuditPrompt,
			AuditResponse:    e.AuditResponse,
		}
	}
	return w.store.WriteLogBatch(ctx, rows)
}

// NoopWriter logs batch counts at debug level when Postgres is not configured.
type NoopWriter struct {
	Logger *slog.Logger
}

// WriteBatch logs the batch size at debug level.
func (w *NoopWriter) WriteBatch(_ context.Context, events []Event) error {
	if w.Logger != nil {
		w.Logger.Debug("telemetry noop batch", "count", len(events))
	}
	return nil
}
