package gateway

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/telemetry"
)

// Target identifies a resolved upstream provider, model name, and pricing.
type Target struct {
	Provider      provider.Provider
	UpstreamModel string
	Prices        router.Prices
}

// Router resolves a public model alias to an ordered list of upstream Targets.
type Router interface {
	Plan(model string) ([]Target, error)
}

// ReadinessCheck represents a named dependency health check evaluated by /readyz.
type ReadinessCheck struct {
	Name  string
	Check func(ctx context.Context) error
}

// Deps holds dependencies required by the gateway Server.
type Deps struct {
	GatewayCtx      context.Context
	Logger          *slog.Logger
	ReadinessChecks []ReadinessCheck
	Clock           func() time.Time
	Router          Router
	SmartRouter     *router.SmartRouter
	Models          []string
	Breakers        *router.BreakerSet
	Auth            TokenVerifier
	Limiter         Limiter
	Redactor        Redactor
	Guardrails      *privacy.Guardrails
	Telemetry       TelemetryEmitter
	Alerts          *telemetry.AlertDispatcher
	Templates       TemplateResolver
	EnableBatches   bool
	Metrics         *telemetry.Metrics
	TracerProvider  trace.TracerProvider
	MetricsToken    string
	Admin           http.Handler
	UI              http.Handler
	L1              *cache.L1
	L2              *cache.L2
	CacheConfig     func() config.CacheConfig
	MaxAttempts     int
}

// Server is the Tachyon HTTP gateway server.
type Server struct {
	cfg          config.ServerConfig
	logger       *slog.Logger
	checks       []ReadinessCheck
	router       Router
	smartRouter  *router.SmartRouter
	models       []string
	breakers     *router.BreakerSet
	auth         TokenVerifier
	limiter      Limiter
	redactor     Redactor
	guardrails   *privacy.Guardrails
	telemetry    TelemetryEmitter
	alerts       *telemetry.AlertDispatcher
	templates    TemplateResolver
	batches      *BatchQueue
	metrics      *telemetry.Metrics
	tracer       trace.TracerProvider
	metricsToken string
	l1           *cache.L1
	l2           *cache.L2
	cacheCfgFn   func() config.CacheConfig
	maxAttempts  int
	clock        func() time.Time
	createdAt    int64
	handler      http.Handler
	ui           http.Handler
	draining     atomic.Bool

	mu   sync.RWMutex
	addr string
}

// NewServer constructs a Server with its route mux and middleware chain.
func NewServer(deps Deps, cfg config.ServerConfig) *Server {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	clock := deps.Clock
	if clock == nil {
		clock = time.Now
	}

	maxAttempts := deps.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxFailoverAttempts
	}

	s := &Server{
		cfg:          cfg,
		logger:       logger,
		checks:       append([]ReadinessCheck(nil), deps.ReadinessChecks...),
		router:       deps.Router,
		smartRouter:  deps.SmartRouter,
		models:       append([]string(nil), deps.Models...),
		breakers:     deps.Breakers,
		auth:         deps.Auth,
		limiter:      deps.Limiter,
		redactor:     deps.Redactor,
		guardrails:   deps.Guardrails,
		telemetry:    deps.Telemetry,
		alerts:       deps.Alerts,
		templates:    deps.Templates,
		metrics:      deps.Metrics,
		tracer:       deps.TracerProvider,
		metricsToken: deps.MetricsToken,
		l1:           deps.L1,
		l2:           deps.L2,
		cacheCfgFn:   deps.CacheConfig,
		maxAttempts:  maxAttempts,
		clock:        clock,
		createdAt:    clock().Unix(),
		ui:           deps.UI,
	}

	if deps.EnableBatches {
		bctx := deps.GatewayCtx
		if bctx == nil {
			bctx = context.Background()
		}
		s.batches = NewBatchQueue(bctx, s)
	}

	if s.metrics != nil && len(s.models) > 0 {
		s.metrics.SetKnownModels(s.models)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	mux.HandleFunc("POST /v1/messages", s.handleAnthropicMessages)
	mux.HandleFunc("POST /v1/embeddings", s.handleEmbeddings)
	mux.HandleFunc("POST /v1/batches", s.handleCreateBatch)
	mux.HandleFunc("GET /v1/batches/{id}", s.handleGetBatch)
	mux.HandleFunc("POST /v1/batches/{id}/cancel", s.handleCancelBatch)
	mux.HandleFunc("GET /v1/models", s.handleModels)
	if deps.Admin != nil {
		mux.Handle("/admin/api/", deps.Admin)
	}
	if deps.UI != nil {
		mux.Handle("GET /ui/", deps.UI)
		mux.HandleFunc("GET /ui", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/ui/", http.StatusMovedPermanently)
		})
	}
	mux.HandleFunc("/", s.handleRoot)

	// Outermost first: Recover -> otelhttp -> Inflight -> RequestID -> AccessLog -> BodyLimit -> Auth -> mux.
	h := AuthMiddleware(deps.Auth)(mux)
	h = BodyLimit(cfg.MaxBodyBytes)(h)
	h = AccessLog(logger, clock)(h)
	h = RequestID()(h)
	h = inflightMiddleware(s.metrics)(h)
	h = telemetry.HTTPMiddleware(s.tracer, "tachyon.http")(h)
	h = Recover(logger)(h)
	s.handler = h

	return s
}

// Handler returns the root http.Handler with all middleware attached.
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Addr returns the bound listener address once Run has started listening,
// or "" before listening begins.
func (s *Server) Addr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.addr
}

// Run listens on cfg.Listen and serves HTTP requests until ctx is cancelled,
// then performs a graceful shutdown bounded by cfg.ShutdownTimeout.
func (s *Server) Run(ctx context.Context) error {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.cfg.Listen)
	if err != nil {
		return fmt.Errorf("gateway: listen %s: %w", s.cfg.Listen, err)
	}

	s.mu.Lock()
	s.addr = ln.Addr().String()
	s.mu.Unlock()

	srv := &http.Server{
		Handler:           s.handler,
		ReadHeaderTimeout: s.cfg.ReadHeaderTimeout,
		IdleTimeout:       s.cfg.IdleTimeout,
		WriteTimeout:      0, // Must stay 0 for SSE streams.
	}

	serveErrCh := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErrCh <- err
	}()

	select {
	case err := <-serveErrCh:
		return err
	case <-ctx.Done():
		s.draining.Store(true)
		if s.cfg.DrainDelay > 0 {
			timer := time.NewTimer(s.cfg.DrainDelay)
			<-timer.C
		}
		timeout := s.cfg.ShutdownTimeout
		if timeout <= 0 {
			timeout = 15 * time.Second
		}
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		shutdownErr := srv.Shutdown(shutdownCtx)
		if s.batches != nil {
			_ = s.batches.Shutdown(shutdownCtx)
		}
		serveErr := <-serveErrCh
		return errors.Join(shutdownErr, serveErr)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	var failing []string
	if s.draining.Load() {
		failing = append(failing, "draining")
	}
	for _, c := range s.checks {
		if c.Check == nil {
			continue
		}
		if err := c.Check(r.Context()); err != nil {
			failing = append(failing, c.Name)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	if len(failing) > 0 {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  "not_ready",
			"failing": failing,
		})
		return
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "ok",
	})
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/" && s.ui != nil && strings.Contains(r.Header.Get("Accept"), "text/html") {
		http.Redirect(w, r, "/ui/", http.StatusFound)
		return
	}
	s.handleNotFound(w, r)
}

func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "not_found", fmt.Sprintf("unknown endpoint: %s %s", r.Method, r.URL.Path))
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.metricsToken != "" {
		hdr := strings.TrimSpace(r.Header.Get("Authorization"))
		var tok string
		if len(hdr) >= 7 && strings.EqualFold(hdr[:7], "Bearer ") {
			tok = strings.TrimSpace(hdr[7:])
		}
		if subtle.ConstantTimeCompare([]byte(tok), []byte(s.metricsToken)) != 1 {
			WriteError(w, http.StatusUnauthorized, ErrTypeAuthentication, "invalid_metrics_token", "invalid metrics token")
			return
		}
	}
	if s.metrics == nil {
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "metrics_disabled", "metrics are not configured")
		return
	}
	s.syncBreakerMetrics()
	s.metrics.Handler().ServeHTTP(w, r)
}

func (s *Server) syncBreakerMetrics() {
	if s.breakers == nil {
		return
	}
	for _, snap := range s.breakers.Snapshots() {
		if s.metrics != nil {
			s.metrics.SetCircuitState(snap.Name, snap.State)
		}
		if s.alerts != nil {
			s.alerts.NotifyBreakerState(snap.Name, snap.State, snap.Trips)
		}
	}
}

func inflightMiddleware(m *telemetry.Metrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if m == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			m.InflightRequests.Inc()
			defer m.InflightRequests.Dec()
			next.ServeHTTP(w, r)
		})
	}
}
