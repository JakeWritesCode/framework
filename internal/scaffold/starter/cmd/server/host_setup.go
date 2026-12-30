package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/config"
	"example.com/you/framework/internal/scaffold/starter/internal/users"
	"example.com/you/framework/telemetry"
)

type hostMetrics struct {
	http *telemetry.HTTPMetrics
	mcp  *telemetry.MCPMetrics
}

func hostRegistry(opts hostOptions) (*prometheus.Registry, error) {
	if opts.Registry != nil {
		return opts.Registry, nil
	}
	return telemetry.NewRegistry()
}

func openHostListeners(cfg config.Config, opts hostOptions) (httpListener, adminListener net.Listener, closeListeners func(), err error) {
	httpListener = opts.HTTPListener
	if httpListener == nil {
		httpListener, err = net.Listen("tcp", cfg.HTTP.Addr)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("listen public HTTP %s: %w", cfg.HTTP.Addr, err)
		}
	}
	adminListener = opts.AdminListener
	if adminListener == nil {
		adminListener, err = net.Listen("tcp", cfg.Admin.Addr)
		if err != nil {
			_ = httpListener.Close()
			return nil, nil, nil, fmt.Errorf("listen admin HTTP %s: %w", cfg.Admin.Addr, err)
		}
	}
	closeListeners = func() {
		_ = adminListener.Close()
		_ = httpListener.Close()
	}
	return httpListener, adminListener, closeListeners, nil
}

func registerHostMetrics(registry *prometheus.Registry, pool *pgxpool.Pool, poolName string) (hostMetrics, error) {
	if poolName == "" {
		poolName = "default"
	}
	httpMetrics, err := telemetry.NewHTTPMetrics(registry)
	if err != nil {
		return hostMetrics{}, fmt.Errorf("register HTTP metrics: %w", err)
	}
	mcpMetrics, err := telemetry.NewMCPMetrics(registry)
	if err != nil {
		return hostMetrics{}, fmt.Errorf("register MCP metrics: %w", err)
	}
	if err := registry.Register(telemetry.NewPoolCollector(pool, poolName)); err != nil {
		return hostMetrics{}, fmt.Errorf("register pool metrics: %w", err)
	}
	return hostMetrics{http: httpMetrics, mcp: mcpMetrics}, nil
}

func identityConfig(cfg config.AuthConfig) identity.Config {
	return identity.Config{
		Issuer:            cfg.Issuer,
		ClientID:          cfg.ClientID,
		ClientSecret:      cfg.ClientSecret,
		RedirectURL:       cfg.RedirectURL,
		LogoutRedirectURL: cfg.LogoutRedirectURL,
		Scopes:            cfg.Scopes,
		SessionTTL:        cfg.SessionTTL,
		CookieSecure:      cfg.CookieSecure,
	}
}

func (h *host) buildRouter(ctx context.Context, opts hostOptions, mcpMetrics *telemetry.MCPMetrics) (chi.Router, error) {
	identityService, err := identity.New(ctx, h.pool, identityConfig(h.cfg.Auth))
	if err != nil {
		return nil, fmt.Errorf("create identity service: %w", err)
	}
	h.auth = identityService

	usersApp, err := users.New(h.pool, users.Config{
		Credentials: identityService.BrowserCredentials,
	})
	if err != nil {
		return nil, fmt.Errorf("create users app: %w", err)
	}
	identityService.SetAccounts(usersApp.Accounts())

	router := chi.NewRouter()
	router.Get("/healthz", h.health)
	router.Get("/readyz", h.ready)
	identityService.Routes(router)
	usersApp.Routes(router)

	if err := h.mountMCP(router, usersApp, opts, mcpMetrics); err != nil {
		return nil, err
	}
	if opts.ExtraRoutes != nil {
		opts.ExtraRoutes(router)
	}
	return router, nil
}

func (h *host) mountMCP(
	router chi.Router,
	usersApp *users.App,
	opts hostOptions,
	mcpMetrics *telemetry.MCPMetrics,
) error {
	mcpServer := mcp.NewServer(&mcp.Implementation{
		Name:    h.cfg.Log.Service,
		Version: h.cfg.Log.Version,
	}, nil)
	usersApp.RegisterTools(mcpServer)
	mcpServer.AddReceivingMiddleware(mcpMetrics.Middleware(h.logger.With("app", "mcp")))

	resource := h.cfg.MCP.Resource
	if resource == "" {
		resource = resourceFromListener(h.httpListener)
	}
	verifier := opts.Verifier
	if verifier == nil {
		verifier = denyAllTokens
	}
	if err := identity.MountMCP(router, mcpServer, identity.MCPConfig{
		Issuer:         h.cfg.MCP.Issuer,
		Resource:       resource,
		AllowedOrigins: h.cfg.MCP.AllowedOrigins,
		Verifier:       verifier,
	}); err != nil {
		return fmt.Errorf("mount MCP: %w", err)
	}
	h.mcpResource = resource
	return nil
}

func (h *host) configureServers(router chi.Router, httpMetrics *telemetry.HTTPMetrics) {
	var publicHandler http.Handler = router
	publicHandler = telemetry.Recover(publicHandler)
	publicHandler = telemetry.LogRequests(h.logger.With("app", "http"), httpMetrics, publicHandler)
	publicHandler = telemetry.RequestID(publicHandler)

	adminMux := http.NewServeMux()
	adminMux.Handle("/metrics", promhttp.HandlerFor(h.registry, promhttp.HandlerOpts{}))

	h.httpServer = &http.Server{
		Handler:           publicHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	h.adminServer = &http.Server{
		Handler:           adminMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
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
