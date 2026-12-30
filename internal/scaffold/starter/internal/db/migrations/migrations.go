// Package migrations embeds the project's numbered Goose SQL migrations.
package migrations

import (
	"context"
	"embed"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/postgres"
)

// Files contains every migration in ascending version order.
//
//go:embed *.sql
var Files embed.FS

// Up applies all pending migrations.
func Up(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.Migrate(ctx, pool, Files)
}
