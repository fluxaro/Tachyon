package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/store"
)

func runKeygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	cfgPath := fs.String("config", "tachyon.yaml", "path to tachyon configuration file")
	name := fs.String("name", "", "human-readable key name")
	modelsFlag := fs.String("models", "*", "comma-separated allowed model glob patterns")
	rpm := fs.Int("rpm", 0, "requests per minute limit")
	tpm := fs.Int("tpm", 0, "tokens per minute limit")
	budgetUSD := fs.Float64("budget-usd", 0, "total budget in USD")
	expires := fs.Duration("expires", 0, "key expiration duration (e.g. 720h)")
	sysPrompt := fs.String("system", "", "mandatory system prompt injected for this key")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *name == "" {
		return errors.New("-name is required")
	}
	if *budgetUSD < 0 {
		return errors.New("-budget-usd must be >= 0")
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.Postgres.DSN == "" {
		return errors.New("postgres.dsn is required for keygen")
	}

	raw, prefix, hash, err := auth.GenerateKey()
	if err != nil {
		return err
	}

	var allowed []string
	for _, m := range strings.Split(*modelsFlag, ",") {
		m = strings.TrimSpace(m)
		if m != "" {
			allowed = append(allowed, m)
		}
	}

	var exp *time.Time
	if *expires > 0 {
		t := time.Now().Add(*expires)
		exp = &t
	}

	vk := &store.VirtualKey{
		Name:           *name,
		KeyPrefix:      prefix,
		KeyHash:        hash,
		AllowedModels:  allowed,
		RPMLimit:       *rpm,
		TPMLimit:       *tpm,
		BudgetMicroUSD: int64(math.Round(*budgetUSD * 1_000_000)),
		SystemPrompt:   *sysPrompt,
		ExpiresAt:      exp,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := store.NewPool(ctx, cfg.Postgres.DSN, store.PoolOptions{})
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := store.NewPGStore(pool).Create(ctx, vk); err != nil {
		return err
	}

	fmt.Println(raw)
	return nil
}
