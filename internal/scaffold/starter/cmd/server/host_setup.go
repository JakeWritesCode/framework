package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/config"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users"
	"github.com/JakeWritesCode/framework/jobs"
	"github.com/JakeWritesCode/framework/problem"
	"github.com/JakeWritesCode/framework/telemetry"
)

type hostMetrics struct {
	http   *telemetry.HTTPMetrics
	mcp    *telemetry.MCPMetrics
	outbox *telemetry.OutboxMetrics
	rabbit *telemetry.RabbitMetrics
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
	outboxMetrics, err := telemetry.NewOutboxMetrics(registry)
	if err != nil {
		return hostMetrics{}, fmt.Errorf("register outbox metrics: %w", err)
	}
	rabbitMetrics, err := telemetry.NewRabbitMetrics(registry)
	if err != nil {
		return hostMetrics{}, fmt.Errorf("register RabbitMQ metrics: %w", err)
	}
	if err := registry.Register(telemetry.NewPoolCollector(pool, poolName)); err != nil {
		return hostMetrics{}, fmt.Errorf("register pool metrics: %w", err)
	}
	return hostMetrics{
		http:   httpMetrics,
		mcp:    mcpMetrics,
		outbox: outboxMetrics,
		rabbit: rabbitMetrics,
	}, nil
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
	if h.cfg.MCP.Issuer != h.cfg.Auth.Issuer {
		return nil, fmt.Errorf("MCP issuer %q must match auth issuer %q", h.cfg.MCP.Issuer, h.cfg.Auth.Issuer)
	}
	services, err := identity.NewServices(ctx, h.pool, identity.ServicesConfig{
		Browser:     identityConfig(h.cfg.Auth),
		Access:      accessConfig(h.cfg),
		HTTPTimeout: h.cfg.Auth.HTTPTimeout,
		Logger:      h.logger,
	})
	if err != nil {
		return nil, fmt.Errorf("create identity services: %w", err)
	}
	h.auth = services.Browser
	h.tokens = services.Access
	built := false
	defer func() {
		if !built {
			h.closeAccessTokens()
		}
	}()

	usersApp, err := users.New(h.pool, users.Config{
		Credentials: identity.BrowserAndAPICredentials(services.Browser, services.Access),
		Outbox:      h.cfg.Outbox,
	})
	if err != nil {
		return nil, fmt.Errorf("create users app: %w", err)
	}
	services.Browser.SetAccounts(usersApp.Accounts())
	services.Access.SetAccounts(usersApp.Accounts())

	jobRegistry := jobs.NewRegistry()
	if opts.RegisterJobs != nil {
		opts.RegisterJobs(jobRegistry.Register)
	}
	usersApp.RegisterJobs(jobRegistry.Register)
	jobClient, err := jobs.NewInsertClient(h.pool, jobRegistry)
	if err != nil {
		return nil, fmt.Errorf("create insert-only job client: %w", err)
	}
	usersApp.SetJobs(jobClient)
	h.jobs = jobClient

	router := chi.NewRouter()
	router.NotFound(hostNotFound)
	router.MethodNotAllowed(hostMethodNotAllowed(router))
	router.Get("/", h.landing)
	router.Get("/healthz", h.health)
	router.Get("/readyz", h.ready)
	services.Browser.Routes(router)
	usersApp.Routes(router)

	mcpServer := mcp.NewServer(&mcp.Implementation{
		Name:    h.cfg.Log.Service,
		Version: h.cfg.Log.Version,
	}, nil)
	usersApp.RegisterTools(mcpServer)
	mcpServer.AddReceivingMiddleware(mcpMetrics.Middleware(h.logger.With("app", "mcp")))
	if err := h.mountMCP(router, mcpServer); err != nil {
		return nil, err
	}
	if opts.ExtraRoutes != nil {
		opts.ExtraRoutes(router)
	}
	built = true
	return router, nil
}

func accessConfig(cfg config.Config) identity.AccessConfig {
	return identity.AccessConfig{
		Issuer: cfg.Auth.Issuer,
		API: identity.AccessAudience{
			Audience:       cfg.API.Audience,
			AllowedClients: cfg.API.AllowedClients,
		},
		MCP: identity.AccessAudience{
			Audience:       cfg.MCP.Resource,
			AllowedClients: cfg.MCP.AllowedClients,
		},
	}
}

func (h *host) mountMCP(
	router chi.Router,
	mcpServer *mcp.Server,
) error {
	if err := identity.MountMCP(router, mcpServer, identity.MCPConfig{
		Issuer:         h.cfg.MCP.Issuer,
		Resource:       h.cfg.MCP.Resource,
		AllowedOrigins: h.cfg.MCP.AllowedOrigins,
		Verifier:       h.tokens.MCPTokenVerifier(),
	}); err != nil {
		return fmt.Errorf("mount MCP: %w", err)
	}
	h.mcpResource = h.cfg.MCP.Resource
	return nil
}

func (h *host) configureServers(router chi.Router, httpMetrics *telemetry.HTTPMetrics) {
	var publicHandler http.Handler = router
	publicHandler = telemetry.Recover(publicHandler)
	publicHandler = telemetry.LogRequests(h.logger.With("app", "http"), httpMetrics, publicHandler)
	publicHandler = telemetry.RequestID(publicHandler)

	adminMux := http.NewServeMux()
	adminMux.Handle("/metrics", promhttp.HandlerFor(h.registry, promhttp.HandlerOpts{}))
	adminMux.HandleFunc("/healthz", h.health)
	adminMux.HandleFunc("/readyz", h.ready)

	h.httpServer = &http.Server{
		Handler:           publicHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	h.adminServer = &http.Server{
		Handler:           adminMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func hostNotFound(w http.ResponseWriter, _ *http.Request) {
	problem.Write(w, problem.New(http.StatusNotFound, "The requested resource was not found."))
}

func hostMethodNotAllowed(router chi.Router) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if allowed := allowedMethods(router, r.URL.Path); len(allowed) > 0 {
			w.Header().Set("Allow", strings.Join(allowed, ", "))
		}
		problem.Write(w, problem.New(http.StatusMethodNotAllowed, "The request method is not allowed."))
	}
}

func allowedMethods(router chi.Router, path string) []string {
	methods := []string{
		http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions,
	}
	allowed := make([]string, 0, len(methods))
	for _, method := range methods {
		if router.Match(chi.NewRouteContext(), method, path) {
			allowed = append(allowed, method)
		}
	}
	return allowed
}
