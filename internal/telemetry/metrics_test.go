package telemetry_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/fluxaro/tachyon/internal/telemetry"
)

func TestMetricsExposition(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := telemetry.NewMetrics(reg)
	m.SetKnownModels([]string{"gpt-4o"})

	m.ObserveRequest("gpt-4o", "openai", 200, "none", 50*time.Millisecond, 20*time.Millisecond, 2*time.Millisecond, 10, 5, 100)
	m.RecordFailover("openai", "anthropic", "503")
	m.SetCircuitState("openai", 1)
	m.RecordCache("l1", "hit")
	m.RecordLimiterDenied("rpm")
	m.SyncPipelineStats(telemetry.Stats{QueueLen: 3, Dropped: 1, Spilled: 2})
	m.InflightRequests.Set(4)
	m.OnReloadSuccess(1)
	m.RecordShadow("ok")

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	m.Handler().ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	body := rr.Body.String()
	expected := []string{
		"tachyon_requests_total",
		"tachyon_request_duration_seconds",
		"tachyon_ttft_seconds",
		"tachyon_tokens_total",
		"tachyon_cost_micro_usd_total",
		"tachyon_failovers_total",
		"tachyon_circuit_state",
		"tachyon_cache_total",
		"tachyon_limiter_denied_total",
		"tachyon_telemetry_queue_depth",
		"tachyon_telemetry_dropped_total",
		"tachyon_telemetry_spilled_total",
		"tachyon_inflight_requests",
		"tachyon_config_reloads_total",
		"tachyon_shadow_total",
		"tachyon_gateway_overhead_seconds",
	}
	for _, name := range expected {
		assert.Contains(t, body, name)
	}
}

func TestMetricsCardinalityAndLabelValidation(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := telemetry.NewMetrics(reg)
	m.SetKnownModels([]string{"gpt-4o"})

	for i := range 1000 {
		unknownModel := fmt.Sprintf("evil-model-%d", i)
		m.ObserveRequest(unknownModel, "openai", 200, "none", 10*time.Millisecond, 5*time.Millisecond, time.Millisecond, 1, 1, 1)
	}
	m.ObserveRequest("gpt-4o", "openai", 200, "none", 10*time.Millisecond, 5*time.Millisecond, time.Millisecond, 1, 1, 1)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == "tachyon_requests_total" {
			// Only "unknown" and "gpt-4o" series exist, never 1000.
			assert.Len(t, mf.GetMetric(), 2)
		}
	}
	assert.Equal(t, "unknown", m.SanitizeModel("non-existent"))
	assert.Equal(t, "gpt-4o", m.SanitizeModel("gpt-4o"))
}

func TestOTelInMemorySpans(t *testing.T) {
	t.Parallel()

	exp := tracetest.NewInMemoryExporter()
	tp := telemetry.NewTracerProviderWithExporter(exp, "tachyon", "test")
	defer func() { _ = tp.Shutdown(context.Background()) }()

	ctx, parent := telemetry.StartSpan(context.Background(), tp, "parent")
	_, child := telemetry.StartSpan(ctx, tp, "upstream",
		attribute.String("provider", "openai"),
		attribute.String("upstream_model", "gpt-4o"),
		attribute.Int("attempt", 1),
	)
	child.End()
	parent.End()

	spans := exp.GetSpans()
	require.Len(t, spans, 2)
	assert.Equal(t, spans[1].SpanContext.TraceID(), spans[0].SpanContext.TraceID())
	for _, s := range spans {
		for _, a := range s.Attributes {
			assert.False(t, strings.Contains(string(a.Key), "prompt"))
		}
	}
}
