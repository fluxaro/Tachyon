package telemetry

import (
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Stats reports point-in-time counters for the telemetry pipeline.
type Stats struct {
	Emitted  int64
	Written  int64
	Dropped  int64
	Spilled  int64
	QueueLen int64
}

type pipelineCounters struct {
	emitted atomic.Int64
	written atomic.Int64
	dropped atomic.Int64
	spilled atomic.Int64
}

// Metrics holds all Prometheus collectors for Tachyon on a dedicated registry.
type Metrics struct {
	reg *prometheus.Registry

	mu          sync.RWMutex
	knownModels map[string]struct{}

	RequestsTotal       *prometheus.CounterVec
	RequestDuration     *prometheus.HistogramVec
	TTFT                *prometheus.HistogramVec
	TokensTotal         *prometheus.CounterVec
	CostMicroUSDTotal   *prometheus.CounterVec
	FailoversTotal      *prometheus.CounterVec
	CircuitState        *prometheus.GaugeVec
	CacheTotal          *prometheus.CounterVec
	LimiterDeniedTotal  *prometheus.CounterVec
	TelemetryQueueDepth prometheus.Gauge
	TelemetryDropped    prometheus.Counter
	TelemetrySpilled    prometheus.Counter
	InflightRequests    prometheus.Gauge
	ConfigReloadsTotal  *prometheus.CounterVec
	ShadowTotal         *prometheus.CounterVec
	GatewayOverhead     prometheus.Histogram
	lastSyncedDropped   int64
	lastSyncedSpilled   int64
	syncMu              sync.Mutex
}

// NewMetrics creates and registers all Tachyon Prometheus metrics on reg.
// If reg is nil, a fresh dedicated prometheus.Registry is created.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}

	m := &Metrics{
		reg:         reg,
		knownModels: make(map[string]struct{}),
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_requests_total",
			Help: "Total number of gateway requests processed.",
		}, []string{"model", "provider", "status_class", "cache"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tachyon_request_duration_seconds",
			Help:    "Total request duration in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"model", "provider"}),
		TTFT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tachyon_ttft_seconds",
			Help:    "Time to first non-empty content token in seconds.",
			Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"model", "provider"}),
		TokensTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_tokens_total",
			Help: "Total tokens processed by direction (prompt or completion).",
		}, []string{"model", "provider", "direction"}),
		CostMicroUSDTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_cost_micro_usd_total",
			Help: "Total estimated or reconciled cost in micro-USD.",
		}, []string{"model", "provider"}),
		FailoversTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_failovers_total",
			Help: "Total upstream failover transitions.",
		}, []string{"from", "to", "reason"}),
		CircuitState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tachyon_circuit_state",
			Help: "Circuit breaker state per provider (0=closed, 1=open, 2=half-open).",
		}, []string{"provider"}),
		CacheTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_cache_total",
			Help: "Total cache lookups by layer and result.",
		}, []string{"layer", "result"}),
		LimiterDeniedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_limiter_denied_total",
			Help: "Total requests denied by the rate/budget limiter.",
		}, []string{"reason"}),
		TelemetryQueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tachyon_telemetry_queue_depth",
			Help: "Current number of queued telemetry events.",
		}),
		TelemetryDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "tachyon_telemetry_dropped_total",
			Help: "Total telemetry events dropped due to full queue or shutdown.",
		}),
		TelemetrySpilled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "tachyon_telemetry_spilled_total",
			Help: "Total telemetry events spilled to disk after DB write failure.",
		}),
		InflightRequests: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tachyon_inflight_requests",
			Help: "Current number of in-flight gateway requests.",
		}),
		ConfigReloadsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_config_reloads_total",
			Help: "Total configuration reload attempts by result.",
		}, []string{"result"}),
		ShadowTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tachyon_shadow_total",
			Help: "Total shadow mirror outcomes by result.",
		}, []string{"result"}),
		GatewayOverhead: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "tachyon_gateway_overhead_seconds",
			Help:    "Time spent in Tachyon excluding upstream wait.",
			Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1},
		}),
	}

	reg.MustRegister(
		m.RequestsTotal,
		m.RequestDuration,
		m.TTFT,
		m.TokensTotal,
		m.CostMicroUSDTotal,
		m.FailoversTotal,
		m.CircuitState,
		m.CacheTotal,
		m.LimiterDeniedTotal,
		m.TelemetryQueueDepth,
		m.TelemetryDropped,
		m.TelemetrySpilled,
		m.InflightRequests,
		m.ConfigReloadsTotal,
		m.ShadowTotal,
		m.GatewayOverhead,
	)

	return m
}

// Registry returns the dedicated Prometheus registry.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.reg
}

// Handler returns an HTTP handler exposing the dedicated registry in Prometheus format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// SetKnownModels replaces the set of valid public model aliases used for
// cardinality-safe Prometheus labeling.
func (m *Metrics) SetKnownModels(models []string) {
	next := make(map[string]struct{}, len(models))
	for _, name := range models {
		if name != "" {
			next[name] = struct{}{}
		}
	}
	m.mu.Lock()
	m.knownModels = next
	m.mu.Unlock()
}

// SanitizeModel returns model if it is a known public alias, or "unknown"
// otherwise to prevent unbounded label cardinality.
func (m *Metrics) SanitizeModel(model string) string {
	if model == "" {
		return "unknown"
	}
	m.mu.RLock()
	_, ok := m.knownModels[model]
	m.mu.RUnlock()
	if !ok {
		return "unknown"
	}
	return model
}

// ObserveRequest records completion metrics for a gateway request.
func (m *Metrics) ObserveRequest(model, prov string, status int, cacheResult string, duration, ttft, overhead time.Duration, promptTok, compTok int, costMicro int64) {
	if m == nil {
		return
	}
	safeModel := m.SanitizeModel(model)
	if prov == "" {
		prov = "none"
	}
	if cacheResult == "" {
		cacheResult = "none"
	}
	sc := statusClass(status)

	m.RequestsTotal.WithLabelValues(safeModel, prov, sc, cacheResult).Inc()
	m.RequestDuration.WithLabelValues(safeModel, prov).Observe(duration.Seconds())
	if ttft > 0 {
		m.TTFT.WithLabelValues(safeModel, prov).Observe(ttft.Seconds())
	}
	if overhead >= 0 {
		m.GatewayOverhead.Observe(overhead.Seconds())
	}
	if promptTok > 0 {
		m.TokensTotal.WithLabelValues(safeModel, prov, "prompt").Add(float64(promptTok))
	}
	if compTok > 0 {
		m.TokensTotal.WithLabelValues(safeModel, prov, "completion").Add(float64(compTok))
	}
	if costMicro > 0 {
		m.CostMicroUSDTotal.WithLabelValues(safeModel, prov).Add(float64(costMicro))
	}
}

// RecordFailover increments the failover counter.
func (m *Metrics) RecordFailover(from, to, reason string) {
	if m == nil {
		return
	}
	if to == "" {
		to = "none"
	}
	if reason == "" {
		reason = "error"
	}
	m.FailoversTotal.WithLabelValues(from, to, reason).Inc()
}

// SetCircuitState updates the circuit breaker gauge (0=closed, 1=open, 2=half-open).
func (m *Metrics) SetCircuitState(providerName string, state int) {
	if m == nil {
		return
	}
	m.CircuitState.WithLabelValues(providerName).Set(float64(state))
}

// RecordCache increments the cache counter for layer ("l1"|"l2"|"all") and result ("hit"|"miss"|"bypass").
func (m *Metrics) RecordCache(layer, result string) {
	if m == nil {
		return
	}
	m.CacheTotal.WithLabelValues(layer, result).Inc()
}

// RecordLimiterDenied increments the limiter denial counter.
func (m *Metrics) RecordLimiterDenied(reason string) {
	if m == nil {
		return
	}
	m.LimiterDeniedTotal.WithLabelValues(reason).Inc()
}

// RecordShadow increments the shadow mirror outcome counter.
func (m *Metrics) RecordShadow(result string) {
	if m == nil {
		return
	}
	m.ShadowTotal.WithLabelValues(result).Inc()
}

// OnReloadSuccess implements gateway.ReloadObserver.
func (m *Metrics) OnReloadSuccess(_ int64) {
	if m == nil {
		return
	}
	m.ConfigReloadsTotal.WithLabelValues("success").Inc()
}

// OnReloadFailure implements gateway.ReloadObserver.
func (m *Metrics) OnReloadFailure(_ error) {
	if m == nil {
		return
	}
	m.ConfigReloadsTotal.WithLabelValues("failure").Inc()
}

// SyncPipelineStats updates the telemetry queue depth, dropped, and spilled
// Prometheus metrics from a Pipeline's Stats snapshot.
func (m *Metrics) SyncPipelineStats(st Stats) {
	if m == nil {
		return
	}
	m.TelemetryQueueDepth.Set(float64(st.QueueLen))

	m.syncMu.Lock()
	if st.Dropped > m.lastSyncedDropped {
		m.TelemetryDropped.Add(float64(st.Dropped - m.lastSyncedDropped))
		m.lastSyncedDropped = st.Dropped
	}
	if st.Spilled > m.lastSyncedSpilled {
		m.TelemetrySpilled.Add(float64(st.Spilled - m.lastSyncedSpilled))
		m.lastSyncedSpilled = st.Spilled
	}
	m.syncMu.Unlock()
}

func statusClass(status int) string {
	switch {
	case status >= 200 && status < 300:
		return "2xx"
	case status >= 300 && status < 400:
		return "3xx"
	case status >= 400 && status < 500:
		return "4xx"
	case status >= 500:
		return "5xx"
	default:
		return "other"
	}
}
