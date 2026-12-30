package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/postgres"
)

func TestConcurrentMigratorsApplySchemaOnce(t *testing.T) {
	dsn := newTestDatabase(t)
	ctx := context.Background()
	env := envForDSN(dsn)

	const migrators = 2
	start := make(chan struct{})
	errs := make(chan error, migrators)
	var wg sync.WaitGroup
	for range migrators {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- run(ctx, []string{"migrate"}, env)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Errorf("concurrent migrate: %v", err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}

	pool := openTestPool(t, dsn)
	var applications int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM goose_db_version WHERE version_id = 1").Scan(&applications); err != nil {
		t.Fatalf("count applied version: %v", err)
	}
	if applications != 1 {
		t.Fatalf("migration version 1 applied %d times, want 1", applications)
	}
}

func TestRepeatMigrationPreservesSeededProfile(t *testing.T) {
	dsn := newTestDatabase(t)
	ctx := context.Background()
	env := envForDSN(dsn)

	if err := run(ctx, []string{"migrate"}, env); err != nil {
		t.Fatalf("first migrate: %v", err)
	}

	pool := openTestPool(t, dsn)
	var profileID string
	if err := pool.QueryRow(
		ctx,
		"INSERT INTO profiles (display_name) VALUES ($1) RETURNING id::text",
		"Ada Lovelace",
	).Scan(&profileID); err != nil {
		t.Fatalf("seed profile: %v", err)
	}
	if _, err := pool.Exec(
		ctx,
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
		"https://issuer.example", "subject-1", profileID,
	); err != nil {
		t.Fatalf("seed binding: %v", err)
	}

	_, err := pool.Exec(
		ctx,
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
		"https://issuer.example", "subject-1", profileID,
	)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "identity_bindings_issuer_subject_key" {
		t.Fatalf("duplicate identity binding error = %v, want unique constraint violation", err)
	}

	if err := run(ctx, []string{"migrate"}, env); err != nil {
		t.Fatalf("repeat migrate: %v", err)
	}

	var displayName string
	if err := pool.QueryRow(
		ctx,
		"SELECT display_name FROM profiles WHERE id = $1::uuid",
		profileID,
	).Scan(&displayName); err != nil {
		t.Fatalf("read seeded profile after repeat migrate: %v", err)
	}
	if displayName != "Ada Lovelace" {
		t.Fatalf("display_name = %q, want %q", displayName, "Ada Lovelace")
	}
	var bindings int
	if err := pool.QueryRow(
		ctx,
		"SELECT count(*) FROM identity_bindings WHERE user_id = $1::uuid",
		profileID,
	).Scan(&bindings); err != nil {
		t.Fatalf("count seeded bindings: %v", err)
	}
	if bindings != 1 {
		t.Fatalf("bindings = %d, want 1", bindings)
	}
}

func TestFailingMigrationLeavesPrecedingVersionUsable(t *testing.T) {
	dsn := newTestDatabase(t)
	ctx := context.Background()
	pool := openTestPool(t, dsn)

	usersSQL, err := migrations.Files.ReadFile("00001_users.sql")
	if err != nil {
		t.Fatalf("read embedded users migration: %v", err)
	}
	valid := &fstest.MapFile{Data: usersSQL}
	firstMigration := fstest.MapFS{"00001_users.sql": valid}
	if err := postgres.Migrate(ctx, pool, firstMigration); err != nil {
		t.Fatalf("apply first migration: %v", err)
	}

	var profileID string
	if err := pool.QueryRow(
		ctx,
		"INSERT INTO profiles (display_name) VALUES ($1) RETURNING id::text",
		"Grace Hopper",
	).Scan(&profileID); err != nil {
		t.Fatalf("seed profile: %v", err)
	}

	brokenSQL := []byte(`-- +goose Up
ALTER TABLE profiles ADD COLUMN broken integer;
SELECT 1 / 0;
-- +goose Down
ALTER TABLE profiles DROP COLUMN broken;
`)
	withFailure := fstest.MapFS{
		"00001_users.sql":  valid,
		"00002_broken.sql": &fstest.MapFile{Data: brokenSQL},
	}
	if err := postgres.Migrate(ctx, pool, withFailure); err == nil {
		t.Fatal("failing migration returned nil error")
	}

	var version int64
	if err := pool.QueryRow(ctx, "SELECT coalesce(max(version_id), 0) FROM goose_db_version").Scan(&version); err != nil {
		t.Fatalf("read migration version: %v", err)
	}
	if version != 1 {
		t.Fatalf("migration version = %d, want 1", version)
	}

	var displayName string
	if err := pool.QueryRow(
		ctx,
		"SELECT display_name FROM profiles WHERE id = $1::uuid",
		profileID,
	).Scan(&displayName); err != nil {
		t.Fatalf("read seeded profile after failed migration: %v", err)
	}
	if displayName != "Grace Hopper" {
		t.Fatalf("display_name = %q, want %q", displayName, "Grace Hopper")
	}
	if _, err := pool.Exec(
		ctx,
		"INSERT INTO profiles (display_name) VALUES ($1)",
		"Katherine Johnson",
	); err != nil {
		t.Fatalf("write profile after failed migration: %v", err)
	}
	var brokenColumns int
	if err := pool.QueryRow(
		ctx,
		`SELECT count(*)
		 FROM information_schema.columns
		 WHERE table_schema = current_schema()
		   AND table_name = 'profiles'
		   AND column_name = 'broken'`,
	).Scan(&brokenColumns); err != nil {
		t.Fatalf("inspect profiles columns: %v", err)
	}
	if brokenColumns != 0 {
		t.Fatal("failed migration left its column behind")
	}
}

func newTestDatabase(t *testing.T) string {
	t.Helper()
	baseDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if baseDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("FRAMEWORK_TEST_DATABASE_URL is not set; run make test-postgres")
	}

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("generate database name: %v", err)
	}
	name := "framework_test_" + hex.EncodeToString(suffix[:])

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create test database: %v", err)
	}
	if err := admin.Close(ctx); err != nil {
		t.Fatalf("close admin connection: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		conn, err := pgx.Connect(cleanupCtx, baseDSN)
		if err != nil {
			t.Errorf("connect admin database for cleanup: %v", err)
			return
		}
		defer func() {
			_ = conn.Close(cleanupCtx)
		}()
		if _, err := conn.Exec(
			cleanupCtx,
			"DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)",
		); err != nil {
			t.Errorf("drop test database: %v", err)
		}
	})

	parsed, err := url.Parse(baseDSN)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	parsed.Path = "/" + name
	return parsed.String()
}

func openTestPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, postgres.Config{URL: dsn})
	if err != nil {
		t.Fatalf("open test pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func envForDSN(dsn string) func(string) string {
	return func(key string) string {
		if key == "DATABASE_URL" {
			return dsn
		}
		return ""
	}
}
