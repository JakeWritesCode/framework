// Command server runs the starter's serve and migrate subcommands.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"example.com/you/framework/internal/scaffold/starter/internal/config"
	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/postgres"
	"example.com/you/framework/telemetry"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	if len(args) != 1 {
		return errors.New("usage: server serve|migrate")
	}

	cfg, err := config.Load(getenv)
	if err != nil {
		return err
	}

	switch args[0] {
	case "migrate":
		pool, err := postgres.Open(ctx, cfg.Database)
		if err != nil {
			return err
		}
		defer pool.Close()
		return migrations.Up(ctx, pool)
	case "serve":
		logger := telemetry.NewLogger(cfg.Log)
		h, err := newHost(ctx, cfg, hostOptions{Logger: logger})
		if err != nil {
			return err
		}
		return h.serve(ctx)
	default:
		return errors.New("usage: server serve|migrate")
	}
}
