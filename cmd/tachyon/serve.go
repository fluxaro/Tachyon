package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/redis/go-redis/v9"

	"github.com/fluxaro/tachyon/internal/admin"
	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/cache"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/gateway"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/store"
	"github.com/fluxaro/tachyon/internal/telemetry"
	"github.com/fluxaro/tachyon/migrations"
	"github.com/fluxaro/tachyon/web"
)

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	cfgPath := fs.String("config", "tachyon.yaml", "path to tachyon configuration file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return serveWithContext(ctx, *cfgPath, nil)
}

func serveWithContext(ctx context.Context, cfgPath string, readyAddrCh chan<- string) error {
	// 1. Config
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// 2. Logger
	logger := newLogger(cfg.Log)

	// 3. OTel
	tp, otelShutdown, err := telemetry.InitTracer(ctx, "tachyon", version, cfg.Telemetry.OTLPEndpoint)
	if err != nil {
		return fmt.Errorf("init otel: %w", err)
	}
	defer func() {
		sCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = otelShutdown(sCtx)
	}()

	// 4. Redis (optional)
	var rdb *redis.Client
	if cfg.Redis.Addr != "" {
		rdb = redis.NewClient(&redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})
		if err := rdb.Ping(ctx).Err(); err != nil {
			_ = rdb.Close()
			return fmt.Errorf("ping redis: %w", err)
		}
		defer func() { _ = rdb.Close() }()
	} else {
		logger.Warn("redis not configured; rate limiter and L1 cache disabled")
	}

	// 5. Postgres (optional) + migration version check
	var pgPool *pgxpool.Pool
	var pgStore *store.PGStore
	if cfg.Postgres.DSN != "" {
		pgPool, err = store.NewPool(ctx, cfg.Postgres.DSN, store.PoolOptions{})
		if err != nil {
			return fmt.Errorf("connect postgres: %w", err)
		}
		defer pgPool.Close()

		if err := verifyMigrationsUpToDate(ctx, pgPool); err != nil {
			return err
		}
		pgStore = store.NewPGStore(pgPool)
	} else {
		logger.Warn("postgres not configured; request_logs, virtual-key DB auth, and L2 cache disabled")
	}

	// 6. Telemetry pipeline + Prometheus metrics
	promMetrics := telemetry.NewMetrics(nil)
	var batchWriter telemetry.BatchWriter
	if pgStore != nil {
		batchWriter = telemetry.NewPGWriter(pgStore)
	}
	telPipe := telemetry.NewPipeline(batchWriter, telemetry.Options{ //nolint:contextcheck // background worker owns its own per-flush ctx
		QueueSize:     cfg.Telemetry.QueueSize,
		BatchSize:     cfg.Telemetry.BatchSize,
		FlushInterval: cfg.Telemetry.FlushInterval,
		Logger:        logger,
	})

	// 7. Limiter
	var lim gateway.Limiter
	if rdb != nil {
		lim = limiter.New(rdb, limiter.Options{Logger: logger})
	}

	// 8. Auth
	var authenticator *auth.Authenticator
	if pgStore != nil {
		authenticator = auth.NewAuthenticator(pgStore, auth.Options{Logger: logger})
	}

	// 9. Providers (+ optional chaos decorator)
	var chaosReg *admin.ChaosRegistry
	if cfg.Admin.ChaosEnabled {
		chaosReg = admin.NewChaosRegistry(nil, nil)
	}
	providers, err := gateway.BuildProviders(cfg.Providers, version)
	if err != nil {
		return err
	}
	if chaosReg != nil {
		for name, p := range providers {
			providers[name] = admin.Wrap(p, chaosReg)
		}
	}

	// 10. Router & Breakers
	tbl, err := router.BuildTable(cfg, providers)
	if err != nil {
		return err
	}
	r := router.New(tbl)
	provNames := make([]string, len(cfg.Providers))
	for i, p := range cfg.Providers {
		provNames[i] = p.Name
	}
	bs := router.NewBreakerSet(router.BreakerConfig{}, provNames)
	r.Filter = bs.Filter

	// 11. Privacy Redactor
	var redactor gateway.Redactor
	if cfg.Privacy.Enabled {
		redactor = privacy.NewRedactor(cfg.Privacy.Detectors)
	}

	// 12. Cache (L1 Redis + L2 pgvector)
	var l1 *cache.L1
	if rdb != nil && cfg.Cache.L1Enabled {
		l1 = cache.NewL1(cache.NewRedisStore(rdb), cache.Options{
			TTL:    cfg.Cache.L1TTL,
			Logger: logger,
		})
	}

	var l2 *cache.L2
	if pgStore != nil && cfg.Cache.L2Enabled && cfg.Cache.L2EmbeddingModel != "" {
		if err := store.VerifyVectorDimension(ctx, pgPool, store.DefaultEmbeddingDimension); err != nil {
			return err
		}
		emb := cache.NewEmbedder(
			&routerEmbedAdapter{r: r},
			&breakerEmbedAdapter{bs: bs},
			cache.EmbedOptions{
				Model:       cfg.Cache.L2EmbeddingModel,
				ExpectedDim: store.DefaultEmbeddingDimension,
			},
		)
		if err := emb.SelfCheck(ctx); err != nil {
			return fmt.Errorf("l2 embedding self-check: %w", err)
		}
		l2 = cache.NewL2(pgStore, emb, cache.L2Options{ //nolint:contextcheck // background worker/janitor own their own per-op ctx
			Threshold: cfg.Cache.L2Threshold,
			Logger:    logger,
		})
	}

	// 13. Reloader & Watcher
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()

	reloader := gateway.NewReloader(watchCtx, cfg, providers, r, bs, gateway.ReloaderOptions{
		AppVersion: version,
		Logger:     logger,
		Observer:   promMetrics,
	})

	watcher, err := config.NewWatcher(cfgPath, config.WatchOptions{Logger: logger})
	if err != nil {
		return err
	}
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		if wErr := watcher.Watch(watchCtx, func(data []byte) {
			if rErr := reloader.ReloadBytes(data); rErr == nil {
				promMetrics.SetKnownModels(r.Models())
			}
		}); wErr != nil {
			logger.Error("config watcher exited", "error", wErr.Error())
		}
	}()

	// 14. Admin API + UI
	liveHub := admin.NewLiveHub()
	var authInvalidator admin.AuthInvalidator
	if authenticator != nil {
		authInvalidator = authenticator
	}
	var keyStore admin.KeyStore
	var statsStore admin.StatsStore
	var teamStore admin.TeamStore
	var templateStore admin.TemplateStore
	var templateResolver gateway.TemplateResolver
	if pgStore != nil {
		keyStore = pgStore
		statsStore = pgStore
		teamStore = pgStore
		templateStore = pgStore
		templateResolver = pgStore
	}
	adminHandler := admin.NewHandler(admin.Deps{
		Enabled:        cfg.Admin.Enabled,
		BootstrapToken: cfg.Admin.BootstrapToken,
		ChaosEnabled:   cfg.Admin.ChaosEnabled,
		Logger:         logger,
		Keys:           keyStore,
		AuthCache:      authInvalidator,
		Stats:          statsStore,
		Breakers:       bs,
		Config:         &reloaderConfigAdapter{rel: reloader},
		Live:           liveHub,
		Chaos:          chaosReg,
		Teams:          teamStore,
		Templates:      templateStore,
		OIDC:           cfg.Admin.OIDC,
	})
	uiHandler := admin.StaticHandler(web.FS())

	// 15. Readiness checks
	var checks []gateway.ReadinessCheck
	if rdb != nil {
		checks = append(checks, gateway.ReadinessCheck{
			Name:  "redis",
			Check: func(c context.Context) error { return rdb.Ping(c).Err() },
		})
	}
	if pgPool != nil {
		checks = append(checks, gateway.ReadinessCheck{
			Name:  "postgres",
			Check: func(c context.Context) error { return pgPool.Ping(c) },
		})
	}
	checks = append(checks, gateway.ReadinessCheck{
		Name: "providers",
		Check: func(_ context.Context) error {
			if len(r.Models()) == 0 {
				return fmt.Errorf("no models configured")
			}
			return nil
		},
	})

	var tokenVerifier gateway.TokenVerifier
	if authenticator != nil {
		tokenVerifier = authenticator
	}

	var alerts *telemetry.AlertDispatcher
	if cfg.Alerts.Enabled && cfg.Alerts.WebhookURL != "" {
		alerts = telemetry.NewAlertDispatcher(ctx, telemetry.AlertOptions{
			WebhookURL:       cfg.Alerts.WebhookURL,
			Format:           cfg.Alerts.Format,
			BudgetThresholds: cfg.Alerts.BudgetThresholds,
			Secret:           cfg.Alerts.Secret,
			Logger:           logger,
		})
	}
	smartRouter, err := router.NewSmartRouter(cfg.SmartRouting)
	if err != nil {
		return fmt.Errorf("smart routing: %w", err)
	}
	guardrails, err := privacy.NewGuardrails(cfg.Guardrails)
	if err != nil {
		return fmt.Errorf("guardrails: %w", err)
	}

	srv := gateway.NewServer(gateway.Deps{ //nolint:contextcheck // GatewayCtx passed via Deps to preserve constructor signature
		GatewayCtx:      ctx,
		Logger:          logger,
		ReadinessChecks: checks,
		Router:          gateway.NewRouterAdapter(r),
		SmartRouter:     smartRouter,
		Models:          r.Models(),
		Breakers:        bs,
		Auth:            tokenVerifier,
		Limiter:         lim,
		Redactor:        redactor,
		Guardrails:      guardrails,
		Telemetry:       telPipe,
		Alerts:          alerts,
		Templates:       templateResolver,
		EnableBatches:   true,
		Metrics:         promMetrics,
		TracerProvider:  tp,
		MetricsToken:    cfg.Admin.MetricsToken,
		Admin:           adminHandler,
		UI:              uiHandler,
		L1:              l1,
		L2:              l2,
		CacheConfig:     reloader.CacheConfig,
	}, cfg.Server)

	if readyAddrCh != nil {
		go func() {
			for {
				if addr := srv.Addr(); addr != "" {
					readyAddrCh <- addr
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
		}()
	}

	logger.Info("starting tachyon", "listen", cfg.Server.Listen, "version", version)
	runErr := srv.Run(ctx)

	// Ordered shutdown: watcher -> reloader -> L2 -> liveHub -> telemetry
	cancelWatch()
	<-watchDone
	reloader.Wait()

	shutdownTimeout := cfg.Server.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 10 * time.Second
	}
	sdCtx, sdCancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer sdCancel()

	if l2 != nil {
		_ = l2.Close(sdCtx)
	}
	if alerts != nil {
		_ = alerts.Shutdown(sdCtx)
	}
	liveHub.Close()
	_ = telPipe.Close(sdCtx)
	logger.Info("tachyon stopped")
	return runErr
}

func verifyMigrationsUpToDate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("set goose dialect: %w", err)
	}
	dbVer, err := goose.GetDBVersionContext(ctx, db)
	if err != nil {
		return fmt.Errorf("check migration version: %w", err)
	}
	migs, err := goose.CollectMigrations(".", 0, goose.MaxVersion)
	if err != nil {
		return fmt.Errorf("collect migrations: %w", err)
	}
	var latest int64
	for _, m := range migs {
		if m.Version > latest {
			latest = m.Version
		}
	}
	if dbVer < latest {
		return fmt.Errorf("database schema version %d is behind latest %d; run 'tachyon migrate up'", dbVer, latest)
	}
	return nil
}

type routerEmbedAdapter struct {
	r *router.Router
}

func (a *routerEmbedAdapter) PlanEmbed(model string) ([]cache.EmbedTarget, error) {
	cands, err := a.r.Plan(model, nil)
	if err != nil {
		return nil, err
	}
	out := make([]cache.EmbedTarget, len(cands))
	for i, c := range cands {
		out[i] = cache.EmbedTarget{
			ProviderName:  c.Name,
			Provider:      c.Provider,
			UpstreamModel: c.UpstreamModel,
		}
	}
	return out, nil
}

type breakerEmbedAdapter struct {
	bs *router.BreakerSet
}

func (a *breakerEmbedAdapter) Allow(providerName string) (cache.EmbedPermit, bool) {
	b := a.bs.Get(providerName)
	if b == nil {
		return nil, true
	}
	return b.Allow()
}

type reloaderConfigAdapter struct {
	rel *gateway.Reloader
}

func (a *reloaderConfigAdapter) RedactedConfig() *config.Config {
	return a.rel.RedactedConfig()
}

func (a *reloaderConfigAdapter) ReloadVersion() (int64, string) {
	v := a.rel.Version()
	return v.Version, v.Hash
}

func newLogger(cfg config.LogConfig) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(cfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level}
	if strings.EqualFold(cfg.Format, "text") {
		return slog.New(slog.NewTextHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, opts))
}
