package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/config"
	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/jobs"
	"example.com/you/framework/outbox"
	"example.com/you/framework/postgres"
	"example.com/you/framework/rabbit"
	"example.com/you/framework/telemetry"
)

type hostOptions struct {
	Logger          *slog.Logger
	Registry        *prometheus.Registry
	HTTPListener    net.Listener
	AdminListener   net.Listener
	ExtraRoutes     func(chi.Router)
	OutboxPublisher outbox.PublishFunc
	RegisterJobs    func(jobs.Registrar)
}

type host struct {
	cfg             config.Config
	logger          *slog.Logger
	registry        *prometheus.Registry
	pool            *pgxpool.Pool
	httpServer      *http.Server
	adminServer     *http.Server
	httpListener    net.Listener
	adminListener   net.Listener
	httpAddr        string
	adminAddr       string
	mcpResource     string
	auth            *identity.Service
	tokens          *identity.AccessTokens
	outbox          *outbox.Relay
	outboxPublisher outbox.PublishFunc
	rabbit          *rabbit.Publisher
	jobs            *jobs.Client
	draining        atomic.Bool
}

func newHost(ctx context.Context, cfg config.Config, opts hostOptions) (*host, error) {
	logger := opts.Logger
	if logger == nil {
		logger = telemetry.NewLogger(cfg.Log)
	}
	registry, err := hostRegistry(opts)
	if err != nil {
		return nil, fmt.Errorf("create metrics registry: %w", err)
	}

	var cleanups []func()
	cleanup := true
	defer func() {
		if cleanup {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
		}
	}()

	pool, err := postgres.Open(ctx, cfg.Database)
	if err != nil {
		return nil, err
	}
	cleanups = append(cleanups, pool.Close)

	jobRegistry := jobs.NewRegistry()
	if opts.RegisterJobs != nil {
		opts.RegisterJobs(jobRegistry.Register)
	}
	jobClient, err := jobs.NewInsertClient(pool, jobRegistry)
	if err != nil {
		return nil, fmt.Errorf("create insert-only job client: %w", err)
	}

	httpListener, adminListener, closeListeners, err := openHostListeners(cfg, opts)
	if err != nil {
		return nil, err
	}
	cleanups = append(cleanups, closeListeners)

	metrics, err := registerHostMetrics(registry, pool, cfg.Database.Name)
	if err != nil {
		return nil, err
	}

	relay, err := outbox.NewRelay(
		pool,
		cfg.Outbox,
		logger.With("app", "outbox"),
		metrics.outbox,
	)
	if err != nil {
		return nil, fmt.Errorf("create outbox relay: %w", err)
	}
	publisher := opts.OutboxPublisher
	var rabbitPublisher *rabbit.Publisher
	if publisher == nil && cfg.Rabbit.URL != "" {
		rabbitPublisher, err = rabbit.NewPublisher(ctx, rabbit.PublisherConfig{
			Config: rabbit.Config{
				URL:      cfg.Rabbit.URL,
				Exchange: cfg.Rabbit.Exchange,
			},
			ExpectedQueues:   cfg.Rabbit.ExpectedQueues,
			ExpectedBindings: cfg.Rabbit.ExpectedBindings,
			Metrics:          metrics.rabbit,
		})
		if err != nil {
			return nil, fmt.Errorf("create RabbitMQ publisher: %w", err)
		}
		cleanups = append(cleanups, func() {
			_ = rabbitPublisher.Close()
		})
		publisher = rabbitPublisher.Publish
	}
	h := &host{
		cfg:             cfg,
		logger:          logger,
		registry:        registry,
		pool:            pool,
		httpListener:    httpListener,
		adminListener:   adminListener,
		httpAddr:        httpListener.Addr().String(),
		adminAddr:       adminListener.Addr().String(),
		outbox:          relay,
		outboxPublisher: publisher,
		rabbit:          rabbitPublisher,
		jobs:            jobClient,
	}
	router, err := h.buildRouter(ctx, opts, metrics.mcp)
	if err != nil {
		return nil, err
	}
	h.configureServers(router, metrics.http)

	cleanup = false
	return h, nil
}

func (h *host) health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (h *host) ready(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if h.draining.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not ready\n"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.pool.Ping(ctx); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not ready\n"))
		return
	}
	if err := migrations.Ready(ctx, h.pool); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not ready\n"))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready\n"))
}

func (h *host) landing(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("<!doctype html><html><head><title>App</title></head><body><h1>App</h1><p><a href=\"/auth/login\">Sign in</a> or <a href=\"/v1/users/me\">read your profile</a>.</p></body></html>\n"))
}

func (h *host) serve(ctx context.Context) error {
	h.logger.Info("server starting", "http_addr", h.httpAddr, "admin_addr", h.adminAddr)

	workerCtx, stopWorkers := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	if interval := h.cfg.Auth.SessionCleanupInterval; interval > 0 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			h.runSessionCleanup(workerCtx, interval)
		}()
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		h.outbox.Run(workerCtx, h.outboxPublisher)
	}()

	type serveResult struct {
		name string
		err  error
	}
	results := make(chan serveResult, 2)
	var servers sync.WaitGroup
	servers.Add(2)
	go func() {
		defer servers.Done()
		results <- serveResult{name: "public", err: normalizeServeError(h.httpServer.Serve(h.httpListener))}
	}()
	go func() {
		defer servers.Done()
		results <- serveResult{name: "admin", err: normalizeServeError(h.adminServer.Serve(h.adminListener))}
	}()

	var errs []error
	select {
	case <-ctx.Done():
	case result := <-results:
		if result.err != nil {
			errs = append(errs, fmt.Errorf("%s server: %w", result.name, result.err))
		}
	}

	h.draining.Store(true)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), h.cfg.HTTP.ShutdownTimeout)
	defer cancel()

	shutdownErrors := make(chan error, 2)
	var shutdowns sync.WaitGroup
	shutdowns.Add(2)
	for _, server := range []*http.Server{h.httpServer, h.adminServer} {
		go func(server *http.Server) {
			defer shutdowns.Done()
			if err := server.Shutdown(shutdownCtx); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					_ = server.Close()
				}
				shutdownErrors <- err
			}
		}(server)
	}
	shutdowns.Wait()
	close(shutdownErrors)
	for err := range shutdownErrors {
		if err != nil {
			errs = append(errs, err)
		}
	}

	servers.Wait()
	close(results)
	for result := range results {
		if result.err != nil {
			errs = append(errs, fmt.Errorf("%s server: %w", result.name, result.err))
		}
	}

	stopWorkers()
	if h.rabbit != nil {
		_ = h.rabbit.Close()
	}
	workersDone := make(chan struct{})
	go func() {
		workers.Wait()
		close(workersDone)
	}()
	select {
	case <-workersDone:
	case <-shutdownCtx.Done():
		errs = append(errs, errors.New("workers did not stop before shutdown timeout"))
	}
	h.closeAccessTokens()
	h.pool.Close()
	h.logger.Info("server stopped")
	return errors.Join(errs...)
}

func (h *host) runSessionCleanup(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cleanupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, err := h.auth.CleanupExpiredSessions(cleanupCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				h.logger.Warn("session cleanup failed", "app", "identity", "error_class", "cleanup_failed")
			}
		}
	}
}

func normalizeServeError(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (h *host) closeAccessTokens() {
	if h.tokens == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.tokens.Close(ctx); err != nil && !errors.Is(err, context.Canceled) {
		h.logger.Warn("access token verifier shutdown failed", "app", "identity", "error_class", "shutdown_failed")
	}
}
