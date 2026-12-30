// Command progress runs the opt-in example subscriber that deletes local
// progress rows after users.deleted.v1 events.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"example.com/you/framework/internal/scaffold/starter/internal/config"
	"example.com/you/framework/internal/scaffold/starter/internal/progress"
	"example.com/you/framework/internal/scaffold/starter/internal/users/events"
	"example.com/you/framework/postgres"
	"example.com/you/framework/rabbit"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, getenv func(string) string) error {
	database, err := config.LoadDatabase(getenv)
	if err != nil {
		return err
	}
	rabbitURL := strings.TrimSpace(getenv("RABBIT_URL"))
	if rabbitURL == "" {
		return errors.New("progress: RABBIT_URL is required")
	}
	pool, err := postgres.Open(ctx, database)
	if err != nil {
		return err
	}
	defer pool.Close()
	app, err := progress.New(pool)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With(
		"service", valueOr(getenv("SERVICE_NAME"), "progress"),
		"environment", valueOr(getenv("ENVIRONMENT"), "development"),
		"app", "progress",
	)
	queue := strings.TrimSpace(getenv("PROGRESS_QUEUE"))
	if queue == "" {
		queue = "progress.users.deleted"
	}
	return app.Run(ctx, rabbit.ConsumerConfig{
		Config: rabbit.Config{
			URL:      rabbitURL,
			Exchange: strings.TrimSpace(getenv("RABBIT_EXCHANGE")),
		},
		Queue:          queue,
		RoutingKeys:    []string{events.UserDeletedV1Type},
		RetryDelay:     time.Second,
		HandlerTimeout: 10 * time.Second,
		Logger:         logger,
	})
}

func valueOr(value, fallback string) string {
	if strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return fallback
}
