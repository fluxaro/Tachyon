package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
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
	Logger          *slog.Logger
	ReadinessChecks []ReadinessCheck
	Clock           func() time.Time
	Router          Router
	Models          []string
	Breakers        *router.BreakerSet
	Auth            TokenVerifier
	Limiter         Limiter
	Redactor        Redactor
	MaxAttempts     int
}

// Server is the Tachyon HTTP gateway server.
type Server struct {
	cfg         config.ServerConfig
	logger      *slog.Logger
	checks      []ReadinessCheck
	router      Router
	models      []string
	breakers    *router.BreakerSet
	auth        TokenVerifier
	limiter     Limiter
	redactor    Redactor
	maxAttempts int
	clock       func() time.Time
	createdAt   int64
	handler     http.Handler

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
		cfg:         cfg,
		logger:      logger,
		checks:      append([]ReadinessCheck(nil), deps.ReadinessChecks...),
		router:      deps.Router,
		models:      append([]string(nil), deps.Models...),
		breakers:    deps.Breakers,
		auth:        deps.Auth,
		limiter:     deps.Limiter,
		redactor:    deps.Redactor,
		maxAttempts: maxAttempts,
		clock:       clock,
		createdAt:   clock().Unix(),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	mux.HandleFunc("POST /v1/embeddings", s.handleEmbeddings)
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("/", s.handleNotFound)

	// Outermost first: Recover -> RequestID -> AccessLog -> BodyLimit -> Auth -> mux.
	h := AuthMiddleware(deps.Auth)(mux)
	h = BodyLimit(cfg.MaxBodyBytes)(h)
	h = AccessLog(logger, clock)(h)
	h = RequestID()(h)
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
		timeout := s.cfg.ShutdownTimeout
		if timeout <= 0 {
			timeout = 15 * time.Second
		}
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		shutdownErr := srv.Shutdown(shutdownCtx)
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

func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "not_found", fmt.Sprintf("unknown endpoint: %s %s", r.Method, r.URL.Path))
}
