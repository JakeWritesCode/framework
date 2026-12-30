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
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/config"
	"example.com/you/framework/internal/scaffold/starter/internal/users"
	"example.com/you/framework/postgres"
	"example.com/you/framework/telemetry"
)

type hostOptions struct {
	Logger        *slog.Logger
	Registry      *prometheus.Registry
	Verifier      auth.TokenVerifier
	HTTPListener  net.Listener
	AdminListener net.Listener
	ExtraRoutes   func(chi.Router)
}

type host struct {
	cfg           config.Config
	logger        *slog.Logger
	registry      *prometheus.Registry
	pool          *pgxpool.Pool
	httpServer    *http.Server
	adminServer   *http.Server
	httpListener  net.Listener
	adminListener net.Listener
	httpAddr      string
	adminAddr     string
	mcpResource   string
	draining      atomic.Bool
}

func newHost(ctx context.Context, cfg config.Config, opts hostOptions) (*host, error) {
	logger := opts.Logger
	if logger == nil {
		logger = telemetry.NewLogger(cfg.Log)
	}
	registry := opts.Registry
	if registry == nil {
		var err error
		registry, err = telemetry.NewRegistry()
		if err != nil {
			return nil, fmt.Errorf("create metrics registry: %w", err)
		}
	}

	pool, err := postgres.Open(ctx, cfg.Database)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			pool.Close()
		}
	}()

	httpListener := opts.HTTPListener
	if httpListener == nil {
		httpListener, err = net.Listen("tcp", cfg.HTTP.Addr)
		if err != nil {
			return nil, fmt.Errorf("listen public HTTP %s: %w", cfg.HTTP.Addr, err)
		}
	}
	defer func() {
		if !success {
			_ = httpListener.Close()
		}
	}()

	adminListener := opts.AdminListener
	if adminListener == nil {
		adminListener, err = net.Listen("tcp", cfg.Admin.Addr)
		if err != nil {
			return nil, fmt.Errorf("listen admin HTTP %s: %w", cfg.Admin.Addr, err)
		}
	}
	defer func() {
		if !success {
			_ = adminListener.Close()
		}
	}()

	httpMetrics, err := telemetry.NewHTTPMetrics(registry)
	if err != nil {
		return nil, fmt.Errorf("register HTTP metrics: %w", err)
	}
	mcpMetrics, err := telemetry.NewMCPMetrics(registry)
	if err != nil {
		return nil, fmt.Errorf("register MCP metrics: %w", err)
	}
	poolName := cfg.Database.Name
	if poolName == "" {
		poolName = "default"
	}
	if err := registry.Register(telemetry.NewPoolCollector(pool, poolName)); err != nil {
		return nil, fmt.Errorf("register pool metrics: %w", err)
	}

	h := &host{
		cfg:           cfg,
		logger:        logger,
		registry:      registry,
		pool:          pool,
		httpListener:  httpListener,
		adminListener: adminListener,
		httpAddr:      httpListener.Addr().String(),
		adminAddr:     adminListener.Addr().String(),
	}

	usersApp, err := users.New(pool, users.Config{})
	if err != nil {
		return nil, fmt.Errorf("create users app: %w", err)
	}

	router := chi.NewRouter()
	router.Get("/healthz", h.health)
	router.Get("/readyz", h.ready)
	usersApp.Routes(router)

	mcpServer := mcp.NewServer(&mcp.Implementation{
		Name:    cfg.Log.Service,
		Version: cfg.Log.Version,
	}, nil)
	usersApp.RegisterTools(mcpServer)
	mcpServer.AddReceivingMiddleware(mcpMetrics.Middleware(logger.With("app", "mcp")))

	resource := cfg.MCP.Resource
	if resource == "" {
		resource = resourceFromListener(httpListener)
	}
	verifier := opts.Verifier
	if verifier == nil {
		verifier = denyAllTokens
	}
	if err := identity.MountMCP(router, mcpServer, identity.MCPConfig{
		Issuer:         cfg.MCP.Issuer,
		Resource:       resource,
		AllowedOrigins: cfg.MCP.AllowedOrigins,
		Verifier:       verifier,
	}); err != nil {
		return nil, fmt.Errorf("mount MCP: %w", err)
	}
	h.mcpResource = resource

	if opts.ExtraRoutes != nil {
		opts.ExtraRoutes(router)
	}

	var publicHandler http.Handler = router
	publicHandler = telemetry.Recover(publicHandler)
	publicHandler = telemetry.LogRequests(logger.With("app", "http"), httpMetrics, publicHandler)
	publicHandler = telemetry.RequestID(publicHandler)

	adminMux := http.NewServeMux()
	adminMux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	h.httpServer = &http.Server{
		Handler:           publicHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	h.adminServer = &http.Server{
		Handler:           adminMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	success = true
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
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready\n"))
}

func (h *host) serve(ctx context.Context) error {
	h.logger.Info("server starting", "http_addr", h.httpAddr, "admin_addr", h.adminAddr)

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

	h.pool.Close()
	h.logger.Info("server stopped")
	return errors.Join(errs...)
}

func normalizeServeError(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func resourceFromListener(listener net.Listener) string {
	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		return "http://" + listener.Addr().String() + "/mcp"
	}
	if host == "" || host == "::" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/mcp"
}

func denyAllTokens(context.Context, string, *http.Request) (*auth.TokenInfo, error) {
	return nil, auth.ErrInvalidToken
}
