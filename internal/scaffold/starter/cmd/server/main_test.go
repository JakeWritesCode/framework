package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JakeWritesCode/framework/identity/authtest"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/postgres"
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

func TestRunRejectsInvalidDatabaseConfigBeforeServerSettings(t *testing.T) {
	err := run(context.Background(), []string{"migrate"}, func(key string) string {
		switch key {
		case "DATABASE_URL":
			return "not a postgres url"
		case "AUTH_SESSION_TTL":
			return "not-a-duration"
		default:
			return ""
		}
	})
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("run migrate error = %v, want invalid DATABASE_URL", err)
	}
}

func TestMigrateIgnoresMalformedServerSettings(t *testing.T) {
	dsn := newTestDatabase(t)
	env := envForDSN(dsn)
	base := env
	env = func(key string) string {
		switch key {
		case "AUTH_SESSION_TTL", "AUTH_HTTP_TIMEOUT", "LOG_LEVEL", "SHUTDOWN_TIMEOUT":
			return "not-valid"
		default:
			return base(key)
		}
	}
	if err := run(context.Background(), []string{"migrate"}, env); err != nil {
		t.Fatalf("migrate with malformed server settings: %v", err)
	}
}

func TestBinarySIGTERMDrainsInFlightRequestAndExitsCleanly(t *testing.T) {
	dsn := newTestDatabase(t)
	pool := openTestPool(t, dsn)
	if err := migrations.Up(context.Background(), pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	provider := authtest.New("test-web-client", "test-web-secret")
	t.Cleanup(provider.Close)

	dir := t.TempDir()
	binary := dir + "/server"
	build := exec.Command("go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build server binary: %v\n%s", err, output)
	}

	httpAddr := freeAddr(t)
	adminAddr := freeAddr(t)
	var output bytes.Buffer
	cmd := exec.Command(binary, "serve")
	cmd.Stdout = &output
	cmd.Stderr = &output
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"DATABASE_URL=" + dsn,
		"HTTP_ADDR=" + httpAddr,
		"ADMIN_ADDR=" + adminAddr,
		"API_AUDIENCE=https://api.example.test/v1",
		"API_ALLOWED_CLIENTS=test-api-client",
		"MCP_ISSUER=" + provider.Issuer,
		"MCP_RESOURCE=https://mcp.example.test/mcp",
		"MCP_ALLOWED_CLIENTS=test-mcp-client",
		"LOG_LEVEL=error",
		"AUTH_ISSUER=" + provider.Issuer,
		"AUTH_CLIENT_ID=" + provider.ClientID,
		"AUTH_CLIENT_SECRET=" + provider.ClientSecret,
		"AUTH_REDIRECT_URL=http://127.0.0.1/auth/callback",
		"AUTH_LOGOUT_REDIRECT_URL=http://127.0.0.1/",
		"AUTH_COOKIE_SECURE=false",
		"AUTH_HTTP_TIMEOUT=2s",
		"SHUTDOWN_TIMEOUT=5s",
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start server binary: %v", err)
	}
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()
	processDone := false
	t.Cleanup(func() {
		if !processDone {
			_ = cmd.Process.Kill()
			<-waitCh
		}
	})

	client := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Get("http://" + httpAddr + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case err := <-waitCh:
			processDone = true
			t.Fatalf("server exited before health check: %v\n%s", err, output.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not become healthy: %v\n%s", err, output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin lock transaction: %v", err)
	}
	if _, err := tx.Exec(context.Background(), "LOCK TABLE sessions IN ACCESS EXCLUSIVE MODE"); err != nil {
		_ = tx.Rollback(context.Background())
		t.Fatalf("lock sessions: %v", err)
	}
	locked := true
	t.Cleanup(func() {
		if locked {
			_ = tx.Rollback(context.Background())
		}
	})

	loginResp := make(chan *http.Response, 1)
	loginErr := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + httpAddr + "/auth/login")
		if err != nil {
			loginErr <- err
			return
		}
		loginResp <- resp
	}()

	deadline = time.Now().Add(3 * time.Second)
	for {
		var waiting int
		if err := pool.QueryRow(
			context.Background(),
			`SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND wait_event_type = 'Lock'
			   AND query ILIKE '%sessions%'`,
		).Scan(&waiting); err == nil && waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("login request did not block on session lock\n%s", output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case err := <-waitCh:
		processDone = true
		t.Fatalf("server exited before draining in-flight request: %v\n%s", err, output.String())
	case <-time.After(150 * time.Millisecond):
	}

	if err := tx.Rollback(context.Background()); err != nil {
		t.Fatalf("release session lock: %v", err)
	}
	locked = false
	select {
	case err := <-loginErr:
		t.Fatalf("login request: %v", err)
	case resp := <-loginResp:
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusFound {
			t.Fatalf("in-flight login status = %d, want 302\n%s", resp.StatusCode, output.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("in-flight login did not complete after lock release\n%s", output.String())
	}
	select {
	case err := <-waitCh:
		processDone = true
		if err != nil {
			t.Fatalf("server exit after SIGTERM: %v\n%s", err, output.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("server did not stop after drain\n%s", output.String())
	}
}

func TestRiverMigrationUpgradesPrecedingSchemaAndRepeats(t *testing.T) {
	dsn := newTestDatabase(t)
	ctx := context.Background()
	pool := openTestPool(t, dsn)

	preceding := fstest.MapFS{}
	for _, name := range []string{
		"00001_users.sql",
		"00002_sessions.sql",
		"00003_outbox.sql",
		"00004_progress.sql",
		"00005_outbox_transport_retries.sql",
	} {
		data, err := migrations.Files.ReadFile(name)
		if err != nil {
			t.Fatalf("read preceding migration %s: %v", name, err)
		}
		preceding[name] = &fstest.MapFile{Data: data}
	}
	if err := postgres.Migrate(ctx, pool, preceding); err != nil {
		t.Fatalf("apply preceding schema: %v", err)
	}
	var profileID string
	if err := pool.QueryRow(
		ctx,
		"INSERT INTO profiles (display_name) VALUES ($1) RETURNING id::text",
		"Upgrade User",
	).Scan(&profileID); err != nil {
		t.Fatalf("seed profile before river migration: %v", err)
	}

	if err := migrations.Up(ctx, pool); err != nil {
		t.Fatalf("upgrade with river migration: %v", err)
	}
	var version int64
	if err := pool.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version").Scan(&version); err != nil {
		t.Fatalf("read schema version after river migration: %v", err)
	}
	if version < 7 {
		t.Fatalf("schema version after river migration = %d, want at least 7", version)
	}
	for _, table := range []string{"river_job", "river_queue", "river_leader", "river_notification"} {
		var exists bool
		if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
			t.Fatalf("check river table %s: %v", table, err)
		}
		if !exists {
			t.Fatalf("river migration did not create table %s", table)
		}
	}
	if err := migrations.Ready(ctx, pool); err != nil {
		t.Fatalf("readiness after river migration: %v", err)
	}
	if err := migrations.Up(ctx, pool); err != nil {
		t.Fatalf("repeat migration with river schema: %v", err)
	}
	var displayName string
	if err := pool.QueryRow(
		ctx,
		"SELECT display_name FROM profiles WHERE id = $1::uuid",
		profileID,
	).Scan(&displayName); err != nil {
		t.Fatalf("read profile after repeat migration: %v", err)
	}
	if displayName != "Upgrade User" {
		t.Fatalf("display_name after repeat migration = %q, want Upgrade User", displayName)
	}
}
