// Command server runs the starter's serve, worker and migrate subcommands.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/config"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/postgres"
	"github.com/JakeWritesCode/framework/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	if len(args) != 1 {
		return errors.New("usage: server serve|worker|migrate")
	}

	switch args[0] {
	case "migrate":
		database, err := config.LoadDatabase(getenv)
		if err != nil {
			return err
		}
		pool, err := postgres.Open(ctx, database)
		if err != nil {
			return err
		}
		defer pool.Close()
		return migrations.Up(ctx, pool)
	case "serve":
		cfg, err := config.Load(getenv)
		if err != nil {
			return err
		}
		logger := telemetry.NewLogger(cfg.Log)
		h, err := newHost(ctx, cfg, hostOptions{Logger: logger})
		if err != nil {
			return err
		}
		return h.serve(ctx)
	case "worker":
		cfg, err := config.LoadWorker(getenv)
		if err != nil {
			return err
		}
		logger := telemetry.NewLogger(cfg.Log)
		w, err := newWorker(ctx, cfg, workerOptions{Logger: logger})
		if err != nil {
			return err
		}
		return w.run(ctx)
	default:
		return errors.New("usage: server serve|worker|migrate")
	}
}
