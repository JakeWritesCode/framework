// Package users is the bundled account application.
package users

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/ingress"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/store"
	"example.com/you/framework/outbox"
)

// Config configures the users application.
type Config struct {
	Credentials       func(http.Handler) http.Handler
	MaxBodyBytes      int64
	RequestTimeout    time.Duration
	WriteRateBurst    int
	WriteRateInterval time.Duration
	Outbox            outbox.Config
}

// App assembles the users store, domain and ingress.
type App struct {
	users    *domain.Service
	handlers *ingress.HTTP
}

// New assembles the users application over the host pool.
func New(pool *pgxpool.Pool, cfg Config) (*App, error) {
	if pool == nil {
		return nil, errors.New("users: nil pool")
	}
	outboxConfig, err := outbox.Normalize(cfg.Outbox)
	if err != nil {
		return nil, fmt.Errorf("users: %w", err)
	}
	repo := store.New(pool, outboxConfig)
	service := domain.New(repo, repo, domain.NewPolicy())
	handlers, err := ingress.New(service, ingress.Config{
		Credentials:       cfg.Credentials,
		MaxBodyBytes:      cfg.MaxBodyBytes,
		RequestTimeout:    cfg.RequestTimeout,
		WriteRateBurst:    cfg.WriteRateBurst,
		WriteRateInterval: cfg.WriteRateInterval,
	})
	if err != nil {
		return nil, fmt.Errorf("users: %w", err)
	}
	return &App{users: service, handlers: handlers}, nil
}

// Routes mounts the users HTTP routes on the host router.
func (a *App) Routes(router chi.Router) {
	a.handlers.Routes(router)
}

// RegisterTools registers the users tools on the host's shared MCP server.
func (a *App) RegisterTools(server *mcp.Server) {
	a.handlers.RegisterTools(server)
}

// Accounts returns the local account policy for identity onboarding and sessions.
func (a *App) Accounts() identity.Accounts {
	return a.users
}
