// Package apptest contains reusable plumbing for application tests.
package apptest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io/fs"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JakeWritesCode/framework/postgres"
)

// Postgres is an isolated schema in the dedicated test database with a pool
// whose every connection starts on that schema.
type Postgres struct {
	Pool   *pgxpool.Pool
	Schema string
}

// WithPostgres creates an isolated schema, applies migrations in it, opens a
// pool configured to use it, and calls fn. Cleanup closes the pool and then
// drops the schema through an independent admin connection.
func WithPostgres(t *testing.T, migrations fs.FS, fn func(Postgres)) {
	t.Helper()
	if migrations == nil {
		t.Fatal("apptest: migrations filesystem is required")
	}
	baseDSN := testDatabaseURL(t)

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("apptest: generate schema name: %v", err)
	}
	schema := "test_" + hex.EncodeToString(suffix[:])

	createSchema(t, baseDSN, schema)
	t.Cleanup(func() {
		dropSchema(t, baseDSN, schema)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, postgres.Config{URL: baseDSN, SearchPath: schema})
	if err != nil {
		t.Fatalf("apptest: open schema pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := postgres.Migrate(ctx, pool, migrations); err != nil {
		t.Fatalf("apptest: migrate schema: %v", err)
	}

	fn(Postgres{Pool: pool, Schema: schema})
}

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	baseDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if baseDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("apptest: FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("apptest: FRAMEWORK_TEST_DATABASE_URL is not set; run make test-postgres")
	}
	return baseDSN
}

func createSchema(t *testing.T, baseDSN, schema string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("apptest: connect admin connection: %v", err)
	}
	defer func() {
		_ = admin.Close(ctx)
	}()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatalf("apptest: create schema: %v", err)
	}
}

func dropSchema(t *testing.T, baseDSN, schema string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Errorf("apptest: connect admin connection for cleanup: %v", err)
		return
	}
	defer func() {
		_ = admin.Close(ctx)
	}()
	if _, err := admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
		t.Errorf("apptest: drop schema %s: %v", schema, err)
	}
}
