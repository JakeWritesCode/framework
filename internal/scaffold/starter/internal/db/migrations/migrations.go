// Package migrations embeds the project's numbered Goose SQL migrations.
package migrations

import (
	"context"
	"embed"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JakeWritesCode/framework/postgres"
)

// Files contains every migration in ascending version order.
//
//go:embed *.sql
var Files embed.FS

// RequiredVersion is the latest schema version serving requires.
const RequiredVersion int64 = 8

// Up applies all pending migrations.
func Up(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.Migrate(ctx, pool, Files)
}

// Ready verifies the minimum required schema read-only.
func Ready(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errors.New("migrations: nil pool")
	}
	var tablesReady bool
	if err := pool.QueryRow(
		ctx,
		`SELECT to_regclass('goose_db_version') IS NOT NULL
		    AND to_regclass('profiles') IS NOT NULL
		    AND to_regclass('identity_bindings') IS NOT NULL
		    AND to_regclass('sessions') IS NOT NULL
		    AND to_regclass('outbox_events') IS NOT NULL
		    AND to_regclass('progress') IS NOT NULL
		    AND to_regclass('river_job') IS NOT NULL
		    AND to_regclass('river_queue') IS NOT NULL
		    AND to_regclass('user_exports') IS NOT NULL`,
	).Scan(&tablesReady); err != nil {
		return err
	}
	if !tablesReady {
		return errors.New("migrations: required tables are missing")
	}
	var version int64
	if err := pool.QueryRow(ctx, "SELECT COALESCE(max(version_id), 0) FROM goose_db_version").Scan(&version); err != nil {
		return err
	}
	if version < RequiredVersion {
		return errors.New("migrations: schema version is behind")
	}
	return nil
}
