package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os/signal"
	"syscall"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/store"
)

func runMigrate(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: tachyon migrate <up|down|status> [-config path]")
	}
	dir := args[0]
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	cfgPath := fs.String("config", "tachyon.yaml", "path to tachyon configuration file")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.Postgres.DSN == "" {
		return errors.New("postgres.dsn is required for migrate")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := store.NewPool(ctx, cfg.Postgres.DSN, store.PoolOptions{})
	if err != nil {
		return err
	}
	defer pool.Close()

	return store.Migrate(ctx, pool, dir)
}
