package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
)

const defaultTransportGracePeriod = 60 * time.Second

// ReloadObserver receives callbacks on configuration reload success or failure.
type ReloadObserver interface {
	OnReloadSuccess(version int64)
	OnReloadFailure(err error)
}

// ConfigVersion identifies the active configuration snapshot.
type ConfigVersion struct {
	Version int64  `json:"version"`
	Hash    string `json:"hash"`
}

// ReloaderOptions configures a hot-reload Reloader.
type ReloaderOptions struct {
	AppVersion  string
	GracePeriod time.Duration
	Logger      *slog.Logger
	Observer    ReloadObserver
}

// Reloader atomically validates and swaps hot-reloadable gateway state
// (providers, routing table, and circuit breakers).
type Reloader struct {
	ctx         context.Context
	mu          sync.Mutex
	cfg         atomic.Pointer[config.Config]
	providers   atomic.Pointer[map[string]provider.Provider]
	router      *router.Router
	breakers    *router.BreakerSet
	appVersion  string
	gracePeriod time.Duration
	logger      *slog.Logger
	observer    ReloadObserver
	version     atomic.Int64
	hash        atomic.Value // string
	wg          sync.WaitGroup
}

// NewReloader creates a Reloader owning any grace-period cleanup goroutines
// bound to ctx.
func NewReloader(
	ctx context.Context,
	initialCfg *config.Config,
	initialProviders map[string]provider.Provider,
	r *router.Router,
	bs *router.BreakerSet,
	opts ReloaderOptions,
) *Reloader {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	grace := opts.GracePeriod
	if grace <= 0 {
		grace = defaultTransportGracePeriod
	}

	rel := &Reloader{
		ctx:         ctx,
		router:      r,
		breakers:    bs,
		appVersion:  opts.AppVersion,
		gracePeriod: grace,
		logger:      logger,
		observer:    opts.Observer,
	}
	rel.cfg.Store(initialCfg)
	rel.providers.Store(&initialProviders)
	rel.version.Store(1)
	rel.hash.Store(hashRedactedConfig(initialCfg))
	return rel
}

// Version returns the monotonic config version and SHA-256 hash of the
// redacted configuration.
func (r *Reloader) Version() ConfigVersion {
	h, _ := r.hash.Load().(string)
	return ConfigVersion{
		Version: r.version.Load(),
		Hash:    h,
	}
}

// CacheConfig returns the active hot-reloaded cache configuration.
func (r *Reloader) CacheConfig() config.CacheConfig {
	if cfg := r.cfg.Load(); cfg != nil {
		return cfg.Cache
	}
	return config.CacheConfig{}
}

// RedactedConfig returns a redacted copy of the active configuration.
func (r *Reloader) RedactedConfig() *config.Config {
	if cfg := r.cfg.Load(); cfg != nil {
		return cfg.Redacted()
	}
	return nil
}

// Wait blocks until all grace-period cleanup goroutines have exited.
func (r *Reloader) Wait() {
	r.wg.Wait()
}

// ReloadBytes parses, validates, and atomically applies new YAML configuration.
// If any step fails, the old configuration remains active.
func (r *Reloader) ReloadBytes(data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	newCfg, err := config.LoadBytes(data)
	if err != nil {
		r.recordFailure(err)
		return err
	}

	newProvs, err := BuildProviders(newCfg.Providers, r.appVersion)
	if err != nil {
		r.recordFailure(err)
		return err
	}

	newTbl, err := router.BuildTable(newCfg, newProvs)
	if err != nil {
		r.recordFailure(err)
		return err
	}

	oldCfg := r.cfg.Load()
	if restartFields := detectRestartRequired(oldCfg, newCfg); len(restartFields) > 0 {
		r.logger.Warn("restart required for", "fields", restartFields)
	}

	r.router.Swap(newTbl)
	if r.breakers != nil {
		names := make([]string, len(newCfg.Providers))
		for i, p := range newCfg.Providers {
			names[i] = p.Name
		}
		r.breakers.Reload(names)
	}

	oldProvs := r.providers.Swap(&newProvs)
	r.cfg.Store(newCfg)
	r.hash.Store(hashRedactedConfig(newCfg))
	ver := r.version.Add(1)

	if oldProvs != nil {
		r.scheduleCloseIdle(*oldProvs)
	}

	if r.observer != nil {
		r.observer.OnReloadSuccess(ver)
	}
	r.logger.Info("config reloaded", "version", ver, "hash", r.Version().Hash)
	return nil
}

func (r *Reloader) recordFailure(err error) {
	r.logger.Error("config reload failed, keeping previous config", "error", err.Error())
	if r.observer != nil {
		r.observer.OnReloadFailure(err)
	}
}

type idleCloser interface {
	CloseIdleConnections()
}

func (r *Reloader) scheduleCloseIdle(provs map[string]provider.Provider) {
	if len(provs) == 0 {
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		timer := time.NewTimer(r.gracePeriod)
		defer timer.Stop()

		select {
		case <-timer.C:
		case <-r.ctx.Done():
		}
		for _, p := range provs {
			if ic, ok := p.(idleCloser); ok {
				ic.CloseIdleConnections()
			}
		}
	}()
}

func detectRestartRequired(oldCfg, newCfg *config.Config) []string {
	if oldCfg == nil || newCfg == nil {
		return nil
	}
	var changed []string
	if oldCfg.Server.Listen != newCfg.Server.Listen {
		changed = append(changed, "server.listen")
	}
	if oldCfg.Redis.Addr != newCfg.Redis.Addr ||
		oldCfg.Redis.Password != newCfg.Redis.Password ||
		oldCfg.Redis.DB != newCfg.Redis.DB {
		changed = append(changed, "redis")
	}
	if oldCfg.Postgres.DSN != newCfg.Postgres.DSN {
		changed = append(changed, "postgres.dsn")
	}
	if oldCfg.Telemetry.QueueSize != newCfg.Telemetry.QueueSize {
		changed = append(changed, "telemetry.queue_size")
	}
	return changed
}

func hashRedactedConfig(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	b, _ := yaml.Marshal(cfg.Redacted())
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
