package postgres

import (
	"context"
	"errors"
	"fmt"
	"hash/crc64"
	"io/fs"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// Migrate applies all pending Goose migrations from migrations using a
// schema-scoped session lock so concurrent migrators of the same schema apply
// each version once while isolated schemas (for example apptest schemas) can
// migrate concurrently without waiting on each other.
func Migrate(ctx context.Context, pool *pgxpool.Pool, migrations fs.FS) error {
	if pool == nil {
		return errors.New("postgres: nil pool")
	}
	if migrations == nil {
		return errors.New("postgres: nil migrations")
	}

	db := stdlib.OpenDBFromPool(pool)
	defer func() {
		_ = db.Close()
	}()

	searchPath := ""
	if pool.Config() != nil && pool.Config().ConnConfig != nil {
		searchPath = strings.TrimSpace(pool.Config().ConnConfig.RuntimeParams["search_path"])
	}
	sessionLocker, err := lock.NewPostgresSessionLocker(
		lock.WithLockID(migrationLockID(searchPath)),
		lock.WithLockTimeout(1, 60),
	)
	if err != nil {
		return fmt.Errorf("postgres: create migration locker: %w", err)
	}
	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		migrations,
		goose.WithSessionLocker(sessionLocker),
		goose.WithDisableGlobalRegistry(true),
		goose.WithSlog(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		return fmt.Errorf("postgres: create migration provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("postgres: apply migrations: %w", err)
	}
	return nil
}

// migrationLockID returns the advisory lock id for a search_path. The default
// search_path keeps goose's standard lock id; explicit schemas get a stable
// lock scoped to that search path so independent schemas do not serialize.
func migrationLockID(searchPath string) int64 {
	if searchPath == "" {
		return lock.DefaultLockID
	}
	return int64(crc64.Checksum([]byte("goose:search_path:"+searchPath), crc64.MakeTable(crc64.ISO)))
}
