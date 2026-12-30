// Command progress runs the opt-in example subscriber that deletes local
// progress rows after users.deleted.v1 events.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"example.com/you/framework/internal/scaffold/starter/internal/config"
	"example.com/you/framework/internal/scaffold/starter/internal/progress"
	"example.com/you/framework/internal/scaffold/starter/internal/users/events"
	"example.com/you/framework/postgres"
	"example.com/you/framework/rabbit"
	"example.com/you/framework/telemetry"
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
	registry, err := telemetry.NewRegistry()
	if err != nil {
		return fmt.Errorf("progress: create metrics registry: %w", err)
	}
	rabbitMetrics, err := telemetry.NewRabbitMetrics(registry)
	if err != nil {
		return fmt.Errorf("progress: create RabbitMQ metrics: %w", err)
	}
	adminAddr := strings.TrimSpace(getenv("PROGRESS_ADMIN_ADDR"))
	if adminAddr == "" {
		adminAddr = strings.TrimSpace(getenv("ADMIN_ADDR"))
	}
	if adminAddr == "" {
		adminAddr = "127.0.0.1:9091"
	}
	listener, err := net.Listen("tcp", adminAddr)
	if err != nil {
		return fmt.Errorf("progress: listen metrics %s: %w", adminAddr, err)
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	metricsServer := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	metricsErr := make(chan error, 1)
	go func() {
		err := metricsServer.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		metricsErr <- err
		if err != nil {
			stop()
		}
	}()
	logger.Info("progress metrics listening", "admin_addr", listener.Addr().String())

	queue := strings.TrimSpace(getenv("PROGRESS_QUEUE"))
	if queue == "" {
		queue = "progress.users.deleted"
	}
	runErr := app.Run(runCtx, rabbit.ConsumerConfig{
		Config: rabbit.Config{
			URL:      rabbitURL,
			Exchange: strings.TrimSpace(getenv("RABBIT_EXCHANGE")),
		},
		Queue:          queue,
		RoutingKeys:    []string{events.UserDeletedV1Type},
		RetryDelay:     time.Second,
		HandlerTimeout: 10 * time.Second,
		Logger:         logger,
		Metrics:        rabbitMetrics,
	})
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsServer.Shutdown(shutdownCtx)
	select {
	case err := <-metricsErr:
		if err != nil {
			return fmt.Errorf("progress: metrics server: %w", err)
		}
	default:
	}
	return runErr
}

func valueOr(value, fallback string) string {
	if strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return fallback
}
