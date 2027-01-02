package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3/lock"
)

func TestMigrationLockID(t *testing.T) {
	t.Parallel()
	if got := migrationLockID(""); got != lock.DefaultLockID {
		t.Fatalf("default lock id = %d, want %d", got, lock.DefaultLockID)
	}
	a, b := migrationLockID("schema_a"), migrationLockID("schema_b")
	if a == b || a == lock.DefaultLockID || b == lock.DefaultLockID {
		t.Fatalf("schema lock ids should differ from each other and default: %d %d", a, b)
	}
}

func TestMigrateSchemaIgnoresDefaultGooseLock(t *testing.T) {
	baseDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if baseDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("FRAMEWORK_TEST_DATABASE_URL is not set; run make test-postgres")
	}
	ctx := context.Background()
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	schema := "test_lock_" + hex.EncodeToString(suffix[:])
	admin, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		_ = admin.Close(ctx)
	})
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	// Hold goose's database-wide default advisory lock. A schema-scoped
	// migrator must not wait on it, otherwise parallel apptest migrations
	// serialize and eventually hit their context deadline.
	if _, err := admin.Exec(ctx, "SELECT pg_advisory_lock($1)", lock.DefaultLockID); err != nil {
		t.Fatal(err)
	}
	pool, err := Open(ctx, Config{URL: baseDSN, SearchPath: schema})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	migrateCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	migrations := fstest.MapFS{
		"00001_lock_test.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nCREATE TABLE lock_test (id integer);\n-- +goose Down\nDROP TABLE lock_test;\n")},
	}
	if err := Migrate(migrateCtx, pool, migrations); err != nil {
		t.Fatalf("Migrate() error = %v, want schema-scoped migration while default lock is held", err)
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('lock_test') IS NOT NULL").Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Fatal("migration did not create table in isolated schema")
	}
}
