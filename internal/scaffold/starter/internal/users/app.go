// Package users is the bundled account application.
package users

import (
	"errors"
	"fmt"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/ingress"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/store"
)

// Config configures the users application.
type Config struct{}

// App assembles the users store, domain and ingress.
type App struct {
	users    *domain.Service
	handlers *ingress.HTTP
}

// New assembles the users application over the host pool.
func New(pool *pgxpool.Pool, _ Config) (*App, error) {
	if pool == nil {
		return nil, errors.New("users: nil pool")
	}
	repo := store.New(pool)
	service := domain.New(repo)
	handlers, err := ingress.New(service)
	if err != nil {
		return nil, fmt.Errorf("users: %w", err)
	}
	return &App{users: service, handlers: handlers}, nil
}

// Routes mounts the users HTTP routes on the host router.
func (a *App) Routes(router chi.Router) {
	a.handlers.Routes(router)
}
