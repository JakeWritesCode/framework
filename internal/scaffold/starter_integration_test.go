package scaffold

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/identity/authtest"
	"github.com/JakeWritesCode/framework/postgres"
	"github.com/JakeWritesCode/framework/telemetry"
)

func TestGeneratedProjectFromLocalProxy(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_STARTER") != "1" {
		t.Skip("FRAMEWORK_TEST_STARTER is not set; run make test-starter")
	}
	adminDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if adminDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("FRAMEWORK_TEST_DATABASE_URL is not set; run make test-starter")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	proxyDir := t.TempDir()
	candidateVersion := "v0.1.0-test." + randomSuffix(t)
	writeCandidateProxy(t, repoRoot, proxyDir, candidateVersion)

	modCacheOut, err := exec.CommandContext(ctx, "go", "env", "GOMODCACHE").CombinedOutput()
	if err != nil {
		t.Fatalf("go env GOMODCACHE: %v: %s", err, modCacheOut)
	}
	modCache := strings.TrimSpace(string(modCacheOut))
	cacheProxy := filepath.Join(modCache, "cache", "download")
	if _, err := os.Stat(cacheProxy); err != nil {
		t.Fatalf("module cache proxy %s unavailable: %v", cacheProxy, err)
	}
	proxyChain := "file://" + filepath.ToSlash(proxyDir) +
		",file://" + filepath.ToSlash(cacheProxy) + ",off"
	baseEnv := commandEnv(map[string]string{
		"GOWORK":    "off",
		"GOPROXY":   proxyChain,
		"GOSUMDB":   "off",
		"GOFLAGS":   "",
		"GONOSUMDB": "*",
	})

	projectDir, err := os.MkdirTemp("", "framework-starter-project-")
	if err != nil {
		t.Fatalf("create project directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(projectDir) })
	if strings.HasPrefix(projectDir+string(os.PathSeparator), repoRoot+string(os.PathSeparator)) {
		t.Fatalf("project directory %s is inside repository %s", projectDir, repoRoot)
	}

	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "init", "example.com/garden")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "get", "-tool", FrameworkModule+"/cmd/framework@"+candidateVersion)
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "init", "--with", "users")

	assertGeneratedProject(t, projectDir, repoRoot)
	ignoreData, err := os.ReadFile(filepath.Join(projectDir, ".gitignore"))
	if err != nil || !strings.Contains(string(ignoreData), ".env\n") {
		t.Fatalf("generated .gitignore missing .env rule: %v %q", err, ignoreData)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "build", "./...")

	databaseName := "starter_" + randomSuffix(t)
	adminConn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	defer func() { _ = adminConn.Close(context.Background()) }()
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		t.Fatalf("create migration database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminConn.Exec(context.Background(),
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
			databaseName)
		_, _ = adminConn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{databaseName}.Sanitize())
	})
	parsedDSN, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	testURL := *parsedDSN
	testURL.Path = "/" + databaseName
	migrationEnv := commandEnv(map[string]string{
		"GOWORK":       "off",
		"GOPROXY":      proxyChain,
		"GOSUMDB":      "off",
		"GOFLAGS":      "",
		"GONOSUMDB":    "*",
		"DATABASE_URL": testURL.String(),
	})
	runTestCommand(t, ctx, projectDir, migrationEnv, "go", "run", "./cmd/server", "migrate")
	runTestCommand(t, ctx, projectDir, migrationEnv, "go", "run", "./cmd/server", "migrate")
	assertMigratedSchema(t, ctx, testURL.String())

	rabbitURL := os.Getenv("FRAMEWORK_TEST_RABBIT_URL")
	if rabbitURL == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_RABBIT") == "1" {
			t.Fatal("FRAMEWORK_TEST_RABBIT_URL is required when FRAMEWORK_REQUIRE_RABBIT=1")
		}
		t.Skip("FRAMEWORK_TEST_RABBIT_URL is not set; run make test-starter")
	}
	runProcessSplitScenario(t, ctx, projectDir, baseEnv, testURL.String(), rabbitURL)
	runUserExportScenario(t, ctx, projectDir, baseEnv, testURL.String())

	apiBefore, err := os.ReadFile(filepath.Join(projectDir, "internal/users/internal/ingress/api/api.gen.go"))
	if err != nil {
		t.Fatalf("read generated bindings before regeneration: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "generate", "./...")
	apiAfter, err := os.ReadFile(filepath.Join(projectDir, "internal/users/internal/ingress/api/api.gen.go"))
	if err != nil {
		t.Fatalf("read generated bindings after regeneration: %v", err)
	}
	if !bytes.Equal(apiBefore, apiAfter) {
		t.Fatal("regenerating OpenAPI bindings changed api.gen.go")
	}

	testEnv := commandEnv(map[string]string{
		"GOWORK":                      "off",
		"GOPROXY":                     proxyChain,
		"GOSUMDB":                     "off",
		"GOFLAGS":                     "",
		"GONOSUMDB":                   "*",
		"FRAMEWORK_REQUIRE_POSTGRES":  "1",
		"FRAMEWORK_TEST_DATABASE_URL": adminDSN,
		"FRAMEWORK_REQUIRE_RABBIT":    os.Getenv("FRAMEWORK_REQUIRE_RABBIT"),
		"FRAMEWORK_TEST_RABBIT_URL":   rabbitURL,
	})
	runTestCommand(t, ctx, projectDir, testEnv, "go", "test", "-race", "-count=1", "./...")

	candidatePath := filepath.Join(t.TempDir(), "framework")
	runTestCommand(t, ctx, repoRoot, commandEnv(map[string]string{"GOWORK": "off"}), "go", "build", "-o", candidatePath, "./cmd/framework")
	directDir, err := os.MkdirTemp("", "framework-starter-direct-")
	if err != nil {
		t.Fatalf("create direct project directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directDir) })
	runTestCommand(t, ctx, directDir, baseEnv, "go", "mod", "init", "example.com/direct")
	runTestCommand(t, ctx, directDir, baseEnv, candidatePath, "init", "--with", "users")
	directMod, err := os.ReadFile(filepath.Join(directDir, "go.mod"))
	if err != nil {
		t.Fatalf("read direct generated go.mod: %v", err)
	}
	if !strings.Contains(string(directMod), FrameworkModule+" "+candidateVersion) {
		t.Fatalf("direct init did not select proxy candidate version:\n%s", directMod)
	}
	runTestCommand(t, ctx, directDir, baseEnv, "go", "build", "./...")

	runStartAppScenario(t, ctx, projectDir, proxyChain, adminDSN, testURL.String(), baseEnv)
}

func TestGeneratedProjectWorkflowChecks(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_STARTER") != "1" {
		t.Skip("FRAMEWORK_TEST_STARTER is not set; run make test-starter")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	proxyDir := t.TempDir()
	candidateVersion := "v0.1.0-test." + randomSuffix(t)
	writeCandidateProxy(t, repoRoot, proxyDir, candidateVersion)
	modCacheOut, err := exec.CommandContext(ctx, "go", "env", "GOMODCACHE").CombinedOutput()
	if err != nil {
		t.Fatalf("go env GOMODCACHE: %v: %s", err, modCacheOut)
	}
	modCache := strings.TrimSpace(string(modCacheOut))
	cacheProxy := filepath.Join(modCache, "cache", "download")
	proxyChain := "file://" + filepath.ToSlash(proxyDir) +
		",file://" + filepath.ToSlash(cacheProxy) + ",off"
	baseEnv := commandEnv(map[string]string{
		"GOWORK":    "off",
		"GOPROXY":   proxyChain,
		"GOSUMDB":   "off",
		"GOFLAGS":   "",
		"GONOSUMDB": "*",
	})
	projectDir, err := os.MkdirTemp("", "framework-workflow-project-")
	if err != nil {
		t.Fatalf("create workflow project directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(projectDir) })
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "init", "example.com/workflow")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "get", "-tool", FrameworkModule+"/cmd/framework@"+candidateVersion)
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "init", "--with", "users")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "startapp", "invoices")

	runTestCommand(t, ctx, projectDir, baseEnv, "make", "check-ci")
	runTestCommand(t, ctx, projectDir, baseEnv, "make", "check")
	runTestCommand(t, ctx, projectDir, baseEnv, "make", "test-postgres")
	runTestCommand(t, ctx, projectDir, baseEnv, "make", "test-rabbit")

	// The Compose target stages its build in a disposable directory and leaves
	// developer files, including a pre-existing vendor tree, untouched.
	envPath := filepath.Join(projectDir, ".env")
	envSentinel := []byte("DEVELOPER_SECRET=leave-me-alone\n")
	if err := os.WriteFile(envPath, envSentinel, 0o600); err != nil {
		t.Fatalf("write sentinel .env: %v", err)
	}
	vendorPath := filepath.Join(projectDir, "vendor")
	if err := os.MkdirAll(vendorPath, 0o755); err != nil {
		t.Fatalf("create sentinel vendor dir: %v", err)
	}
	vendorSentinel := filepath.Join(vendorPath, "keep.txt")
	if err := os.WriteFile(vendorSentinel, []byte("keep-vendor\n"), 0o644); err != nil {
		t.Fatalf("write sentinel vendor file: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "make", "test-compose")
	if got, err := os.ReadFile(envPath); err != nil || !bytes.Equal(got, envSentinel) {
		t.Fatalf("test-compose changed sentinel .env: err=%v content=%q", err, got)
	}
	if info, err := os.Stat(envPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("test-compose changed .env permissions: %v %v", info, err)
	}
	if got, err := os.ReadFile(vendorSentinel); err != nil || string(got) != "keep-vendor\n" {
		t.Fatalf("test-compose changed sentinel vendor: err=%v content=%q", err, got)
	}
	if err := os.Remove(envPath); err != nil {
		t.Fatalf("remove sentinel .env: %v", err)
	}
	if err := os.RemoveAll(vendorPath); err != nil {
		t.Fatalf("remove sentinel vendor: %v", err)
	}

	// A changed app contract must fail CI until bindings are regenerated.
	invoicesSpecPath := filepath.Join(projectDir, "internal", "invoices", "openapi.yaml")
	invoicesSpec, err := os.ReadFile(invoicesSpecPath)
	if err != nil {
		t.Fatalf("read invoices OpenAPI contract: %v", err)
	}
	driftedSpec := bytes.Replace(invoicesSpec, []byte("title: App API"), []byte("title: App API Drift"), 1)
	if bytes.Equal(driftedSpec, invoicesSpec) {
		t.Fatal("invoices OpenAPI contract did not contain expected title")
	}
	if err := os.WriteFile(invoicesSpecPath, driftedSpec, 0o644); err != nil {
		t.Fatalf("write drifted invoices contract: %v", err)
	}
	driftOutput, err := runTestCommandOutputErr(t, ctx, projectDir, baseEnv, "make", "check-generated")
	if err == nil {
		t.Fatalf("check-generated passed with stale invoices bindings:\n%s", driftOutput)
	}
	if err := os.WriteFile(invoicesSpecPath, invoicesSpec, 0o644); err != nil {
		t.Fatalf("restore invoices contract: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "make", "check-generated")
}

func assertGeneratedProject(t *testing.T, projectDir, repoRoot string) {
	t.Helper()
	forbidden := []string{
		".env",
		"fixes.md",
		"plan.md",
		".idea",
		"go.work",
	}
	for _, relative := range forbidden {
		if _, err := os.Lstat(filepath.Join(projectDir, relative)); err == nil {
			t.Errorf("generated project contains excluded file %q", relative)
		}
	}
	modBytes, err := os.ReadFile(filepath.Join(projectDir, "go.mod"))
	if err != nil {
		t.Fatalf("read generated go.mod: %v", err)
	}
	mod := string(modBytes)
	if strings.Contains(mod, "replace ") || strings.Contains(mod, "=>") {
		t.Errorf("generated go.mod contains a replacement:\n%s", mod)
	}
	if !strings.Contains(mod, "\n\t"+FrameworkModule+"/cmd/framework\n") {
		t.Errorf("generated go.mod does not pin the framework tool:\n%s", mod)
	}
	for _, tool := range []string{OapiCodegenPackage, GolangciLintPackage, ActionlintPackage} {
		if !strings.Contains(mod, "\n\t"+tool+"\n") {
			t.Errorf("generated go.mod does not pin %s:\n%s", tool, mod)
		}
	}
	if err := filepath.WalkDir(projectDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(projectDir, path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte(repoRoot)) {
			t.Errorf("generated file %s contains checkout path %s", relative, repoRoot)
		}
		if strings.HasSuffix(path, ".go") || strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".sql") {
			if bytes.Contains(data, []byte(StarterImportPrefix)) {
				t.Errorf("generated file %s still contains starter import prefix", relative)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("scan generated project: %v", err)
	}
	for _, required := range []string{
		"cmd/server/main.go",
		"cmd/server/worker.go",
		"internal/users/app.go",
		"internal/users/openapi.yaml",
		"internal/users/users_test.go",
		"internal/db/migrations/00001_users.sql",
		"internal/db/migrations/00004_progress.sql",
		"internal/db/migrations/00006_river.sql",
		"internal/db/migrations/00007_user_exports.sql",
		"internal/db/migrations/00008_user_export_failed.sql",
		"compose.yaml",
		"compose.test.yaml",
		"Makefile",
		".golangci.yml",
		".github/workflows/ci.yml",
		"Dockerfile",
		".dockerignore",
		"deploy/logto/compose.yaml",
		"deploy/logto/README.md",
		"ops/alloy/config.alloy",
		"ops/prometheus/scrape.yml",
		"ops/grafana/dashboards/api.json",
		"ops/grafana/dashboards/background.json",
		"ops/grafana/provisioning/dashboards/dashboards.yaml",
		"ops/grafana/provisioning/datasources/datasources.yaml",
		"ops/README.md",
		".env.example",
		".gitignore",
	} {
		if _, err := os.Stat(filepath.Join(projectDir, filepath.FromSlash(required))); err != nil {
			t.Errorf("generated project missing %s: %v", required, err)
		}
	}
}

func assertMigratedSchema(t *testing.T, ctx context.Context, dsn string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect migrated database: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var version int64
	if err := conn.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version WHERE is_applied").Scan(&version); err != nil {
		t.Fatalf("read goose version: %v", err)
	}
	if version < 8 {
		t.Fatalf("goose version = %d, want at least 8", version)
	}
	for _, table := range []string{"profiles", "identity_bindings", "sessions", "outbox_events", "progress", "river_job", "river_queue", "user_exports"} {
		var exists bool
		if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Errorf("migrated database missing table %s", table)
		}
	}
}

func escapeModulePath(modulePath string) string {
	var b strings.Builder
	for _, r := range modulePath {
		if r >= 'A' && r <= 'Z' {
			b.WriteByte('!')
			b.WriteRune(r + ('a' - 'A'))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func writeCandidateProxy(t *testing.T, repoRoot, proxyDir, version string) {
	t.Helper()
	moduleDir := filepath.Join(proxyDir, filepath.FromSlash(escapeModulePath(FrameworkModule)), "@v")
	if err := os.MkdirAll(moduleDir, 0o755); err != nil {
		t.Fatalf("create proxy module directory: %v", err)
	}
	files := candidateProxyFiles(t, repoRoot)
	zipPath := filepath.Join(moduleDir, version+".zip")
	zipFile, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create module zip: %v", err)
	}
	writer := zip.NewWriter(zipFile)
	prefix := FrameworkModule + "@" + version + "/"
	for _, relative := range files {
		data, err := os.ReadFile(filepath.Join(repoRoot, filepath.FromSlash(relative)))
		if err != nil {
			t.Fatalf("read candidate file %s: %v", relative, err)
		}
		header := &zip.FileHeader{Name: prefix + relative, Method: zip.Deflate}
		header.SetMode(0o644)
		entry, err := writer.CreateHeader(header)
		if err != nil {
			t.Fatalf("write zip header %s: %v", relative, err)
		}
		if _, err := entry.Write(data); err != nil {
			t.Fatalf("write zip entry %s: %v", relative, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close module zip writer: %v", err)
	}
	if err := zipFile.Close(); err != nil {
		t.Fatalf("close module zip: %v", err)
	}
	modData, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		t.Fatalf("read candidate go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(moduleDir, version+".mod"), modData, 0o644); err != nil {
		t.Fatalf("write proxy .mod: %v", err)
	}
	infoJSON := fmt.Sprintf(`{"Version":%q,"Time":"2026-12-30T00:00:00Z"}`, version)
	if err := os.WriteFile(filepath.Join(moduleDir, version+".info"), []byte(infoJSON), 0o644); err != nil {
		t.Fatalf("write proxy .info: %v", err)
	}
	if err := os.WriteFile(filepath.Join(moduleDir, "list"), []byte(version+"\n"), 0o644); err != nil {
		t.Fatalf("write proxy list: %v", err)
	}
}

func candidateProxyFiles(t *testing.T, repoRoot string) []string {
	t.Helper()
	cmd := exec.Command("git", "-C", repoRoot, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("list tracked candidate files: %v\n%s", err, out)
	}
	topLevel := map[string]bool{
		"apptest": true, "cmd": true, "identity": true, "internal": true,
		"jobs": true, "outbox": true, "postgres": true, "problem": true,
		"rabbit": true, "telemetry": true,
	}
	starterManifestSet := make(map[string]bool, len(starterManifest))
	for _, entry := range starterManifest {
		starterManifestSet[strings.TrimPrefix(entry, "starter/")] = true
	}
	const starterPrefix = "internal/scaffold/starter/"
	var files []string
	for _, relative := range strings.Split(string(out), "\x00") {
		if relative == "" {
			continue
		}
		if relative != "go.mod" && relative != "go.sum" {
			root, _, _ := strings.Cut(relative, "/")
			if !topLevel[root] {
				continue
			}
		}
		if strings.HasPrefix(relative, starterPrefix) {
			starterPath := strings.TrimPrefix(relative, starterPrefix)
			if !starterManifestSet[starterPath] {
				continue
			}
		}
		if filepath.Base(relative) == ".env" {
			continue
		}
		files = append(files, relative)
	}
	sort.Strings(files)
	return files
}

func configureCommandCancellation(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		if command.Process == nil {
			return nil
		}
		return syscall.Kill(-command.Process.Pid, syscall.SIGTERM)
	}
	command.WaitDelay = 10 * time.Second
}

func runTestCommand(t *testing.T, ctx context.Context, dir string, env []string, name string, args ...string) {
	t.Helper()
	command := exec.CommandContext(ctx, name, args...)
	configureCommandCancellation(command)
	command.Dir = dir
	command.Env = env
	out, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s failed: %v\n%s", name, strings.Join(args, " "), err, out)
	}
}

func commandEnv(overrides map[string]string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		key, _, _ := strings.Cut(entry, "=")
		if _, overridden := overrides[key]; overridden {
			continue
		}
		out = append(out, entry)
	}
	keys := make([]string, 0, len(overrides))
	for key := range overrides {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		out = append(out, key+"="+overrides[key])
	}
	return out
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	return hex.EncodeToString(raw[:])
}

func TestAddUsersToExistingModulePreservesDataAndConflicts(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_STARTER") != "1" {
		t.Skip("FRAMEWORK_TEST_STARTER is not set; run make test-starter")
	}
	adminDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if adminDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("FRAMEWORK_TEST_DATABASE_URL is not set; run make test-starter")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	proxyDir := t.TempDir()
	candidateVersion := "v0.1.0-test." + randomSuffix(t)
	writeCandidateProxy(t, repoRoot, proxyDir, candidateVersion)
	proxyChain, err := localProxyChain(proxyDir)
	if err != nil {
		t.Fatalf("build local proxy chain: %v", err)
	}
	baseEnv := starterTestEnv(proxyChain, nil)

	projectDir, err := os.MkdirTemp("", "framework-existing-project-")
	if err != nil {
		t.Fatalf("create existing project directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(projectDir) })
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "init", "example.com/existing")

	existingSQL := "-- +goose Up\nCREATE TABLE garden_notes (\n    id serial PRIMARY KEY,\n    body text NOT NULL\n);\n\n-- +goose Down\nDROP TABLE garden_notes;\n"
	migrationsDir := filepath.Join(projectDir, "internal", "db", "migrations")
	if err := os.MkdirAll(migrationsDir, 0o755); err != nil {
		t.Fatalf("create existing migrations dir: %v", err)
	}
	existingMigrationPath := filepath.Join(migrationsDir, "00001_existing.sql")
	if err := os.WriteFile(existingMigrationPath, []byte(existingSQL), 0o644); err != nil {
		t.Fatalf("write existing migration: %v", err)
	}
	hostSentinel := "package main\n\n// hand-written host marker\nfunc main() {}\n"
	configSentinel := "package config\n\n// hand-written config marker\n"
	composeSentinel := "# existing deployment marker\nservices: {}\n"
	workflowSentinel := "name: Existing CI\non: workflow_dispatch\npermissions:\n  contents: read\njobs:\n  existing:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo existing\n"
	for relative, content := range map[string]string{
		"cmd/server/main.go":        hostSentinel,
		"internal/config/config.go": configSentinel,
		"compose.yaml":              composeSentinel,
		".github/workflows/ci.yml":  workflowSentinel,
	} {
		target := filepath.Join(projectDir, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatalf("create sentinel dir for %s: %v", relative, err)
		}
		if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
			t.Fatalf("write sentinel %s: %v", relative, err)
		}
	}

	databaseName := "addusers_" + randomSuffix(t)
	adminConn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	t.Cleanup(func() { _ = adminConn.Close(context.Background()) })
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		t.Fatalf("create existing project database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminConn.Exec(context.Background(),
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
			databaseName)
		_, _ = adminConn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{databaseName}.Sanitize())
	})
	parsedDSN, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	testURL := *parsedDSN
	testURL.Path = "/" + databaseName

	pool, err := postgres.Open(ctx, postgres.Config{URL: testURL.String()})
	if err != nil {
		t.Fatalf("open existing project database: %v", err)
	}
	defer pool.Close()
	existingFS := fstest.MapFS{
		"00001_existing.sql": &fstest.MapFile{Data: []byte(existingSQL)},
	}
	if err := postgres.Migrate(ctx, pool, existingFS); err != nil {
		t.Fatalf("apply existing migration: %v", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO garden_notes (body) VALUES ('keep existing data')"); err != nil {
		t.Fatalf("seed existing data: %v", err)
	}

	runTestCommand(t, ctx, projectDir, baseEnv, "go", "get", "-tool", FrameworkModule+"/cmd/framework@"+candidateVersion)
	addOutput := runTestCommandOutput(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "add", "users")
	for _, want := range []string{
		`"example.com/existing/internal/users"`,
		`"example.com/existing/internal/db/migrations"`,
		`"github.com/JakeWritesCode/framework/identity"`,
		"users.New(pool, users.Config{",
		"services.Browser.SetAccounts(usersApp.Accounts())",
		"services.Access.SetAccounts(usersApp.Accounts())",
		"usersApp.Routes(router)",
		"usersApp.RegisterTools(mcpServer)",
		"jobs.NewInsertClient(pool, jobRegistry)",
		"usersApp.SetJobs(jobClient)",
		"migrations.Up(ctx, pool)",
		"migrations.Ready(ctx, pool)",
		"internal/db/migrations/00002_users.sql",
	} {
		if !strings.Contains(addOutput, want) {
			t.Errorf("add users output missing %q:\n%s", want, addOutput)
		}
	}

	for relative, want := range map[string]string{
		"internal/users/app.go":                "",
		"internal/progress/app.go":             "",
		"internal/db/migrations/migrations.go": "",
	} {
		path := filepath.Join(projectDir, filepath.FromSlash(relative))
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read added file %s: %v", relative, err)
		}
		if bytes.Contains(data, []byte(StarterImportPrefix)) {
			t.Errorf("added file %s still contains starter import prefix", relative)
		}
		if want != "" && string(data) != want {
			t.Errorf("added file %s content mismatch", relative)
		}
	}
	for _, migrationName := range []string{"00002_users.sql", "00003_sessions.sql", "00004_outbox.sql", "00005_progress.sql", "00006_outbox_transport_retries.sql", "00007_river.sql", "00008_user_exports.sql", "00009_user_export_failed.sql"} {
		path := filepath.Join(migrationsDir, migrationName)
		if _, err := os.Stat(path); err != nil {
			t.Errorf("allocated migration %s missing: %v", migrationName, err)
		}
	}
	for relative, want := range map[string]string{
		"internal/db/migrations/00001_existing.sql": existingSQL,
		"cmd/server/main.go":                        hostSentinel,
		"internal/config/config.go":                 configSentinel,
		"compose.yaml":                              composeSentinel,
		".github/workflows/ci.yml":                  workflowSentinel,
	} {
		data, err := os.ReadFile(filepath.Join(projectDir, filepath.FromSlash(relative)))
		if err != nil {
			t.Fatalf("read preserved file %s: %v", relative, err)
		}
		if string(data) != want {
			t.Errorf("existing file %s was modified", relative)
		}
	}
	if _, err := os.Stat(filepath.Join(projectDir, "cmd", "server", "worker.go")); !os.IsNotExist(err) {
		t.Errorf("add users should not add cmd/server host files: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "build", "./...")

	applyMigrateMain := `package main

import (
	"context"
	"fmt"
	"os"

	"example.com/existing/internal/db/migrations"
	"github.com/JakeWritesCode/framework/postgres"
)

func main() {
	ctx := context.Background()
	pool, err := postgres.Open(ctx, postgres.Config{URL: os.Getenv("DATABASE_URL")})
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	if err := migrations.Up(ctx, pool); err != nil {
		panic(err)
	}
	if err := migrations.Ready(ctx, pool); err != nil {
		panic(err)
	}
	fmt.Println("migrations wired")
}
`
	applyPath := filepath.Join(projectDir, "cmd", "applymigrate", "main.go")
	if err := os.MkdirAll(filepath.Dir(applyPath), 0o755); err != nil {
		t.Fatalf("create migration wiring directory: %v", err)
	}
	if err := os.WriteFile(applyPath, []byte(applyMigrateMain), 0o644); err != nil {
		t.Fatalf("write migration wiring command: %v", err)
	}
	runTestCommand(t, ctx, projectDir, starterTestEnv(proxyChain, map[string]string{
		"DATABASE_URL": testURL.String(),
	}), "go", "run", "./cmd/applymigrate")
	var existingBody string
	if err := pool.QueryRow(ctx, "SELECT body FROM garden_notes LIMIT 1").Scan(&existingBody); err != nil {
		t.Fatalf("read existing data after migration: %v", err)
	}
	if existingBody != "keep existing data" {
		t.Fatalf("existing data = %q, want preserved row", existingBody)
	}
	var version int64
	if err := pool.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version WHERE is_applied").Scan(&version); err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	if version != 9 {
		t.Fatalf("schema version after add users migration = %d, want 9", version)
	}
	assertMigratedSchema(t, ctx, testURL.String())

	testEnv := starterTestEnv(proxyChain, map[string]string{
		"FRAMEWORK_REQUIRE_POSTGRES":  "1",
		"FRAMEWORK_TEST_DATABASE_URL": adminDSN,
		"FRAMEWORK_REQUIRE_RABBIT":    "",
		"FRAMEWORK_TEST_RABBIT_URL":   "",
	})
	runTestCommand(t, ctx, projectDir, testEnv, "go", "test", "-race", "-count=1", "./...")

	appPath := filepath.Join(projectDir, "internal", "users", "app.go")
	appData, err := os.ReadFile(appPath)
	if err != nil {
		t.Fatalf("read users app for edit: %v", err)
	}
	projectEdit := append(appData, []byte("\n// project-specific edit preserved\n")...)
	if err := os.WriteFile(appPath, projectEdit, 0o644); err != nil {
		t.Fatalf("apply project-specific edit: %v", err)
	}
	before := snapshotProjectFiles(t, projectDir)

	initOutput, err := runTestCommandOutputErr(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "init", "--with", "users")
	if err == nil {
		t.Fatalf("init succeeded after project files exist:\n%s", initOutput)
	}
	if !strings.Contains(initOutput, "refusing to overwrite") && !strings.Contains(initOutput, "use go tool framework add users") {
		t.Fatalf("init conflict output did not explain conflict or migration guidance:\n%s", initOutput)
	}
	assertProjectSnapshotEqual(t, before, snapshotProjectFiles(t, projectDir), "init conflict")

	addAgainOutput, err := runTestCommandOutputErr(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "add", "users")
	if err == nil {
		t.Fatalf("add users succeeded after project files exist:\n%s", addAgainOutput)
	}
	if !strings.Contains(addAgainOutput, "refusing to overwrite") {
		t.Fatalf("add conflict output did not explain conflict:\n%s", addAgainOutput)
	}
	assertProjectSnapshotEqual(t, before, snapshotProjectFiles(t, projectDir), "add conflict")

	runTestCommand(t, ctx, projectDir, testEnv, "go", "test", "-race", "-count=1", "./...")
	editedData, err := os.ReadFile(appPath)
	if err != nil {
		t.Fatalf("read edited users app: %v", err)
	}
	if !bytes.Contains(editedData, []byte("project-specific edit preserved")) {
		t.Fatal("project-specific edit was lost")
	}
	if err := pool.QueryRow(ctx, "SELECT body FROM garden_notes LIMIT 1").Scan(&existingBody); err != nil {
		t.Fatalf("read existing data at end: %v", err)
	}
	if existingBody != "keep existing data" {
		t.Fatalf("existing data at end = %q, want preserved row", existingBody)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "startapp", "invoices")
	workflowAfterStartApp, err := os.ReadFile(filepath.Join(projectDir, ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatalf("read custom workflow after startapp: %v", err)
	}
	if string(workflowAfterStartApp) != workflowSentinel {
		t.Fatalf("add users/startapp modified custom workflow:\n%s", workflowAfterStartApp)
	}
}

func localProxyChain(proxyDir string) (string, error) {
	out, err := exec.Command("go", "env", "GOMODCACHE").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("go env GOMODCACHE: %w: %s", err, out)
	}
	cacheProxy := filepath.Join(strings.TrimSpace(string(out)), "cache", "download")
	if _, err := os.Stat(cacheProxy); err != nil {
		return "", fmt.Errorf("module cache proxy %s unavailable: %w", cacheProxy, err)
	}
	return "file://" + filepath.ToSlash(proxyDir) + ",file://" + filepath.ToSlash(cacheProxy) + ",off", nil
}

func starterTestEnv(proxyChain string, extra map[string]string) []string {
	overrides := map[string]string{
		"GOWORK":    "off",
		"GOPROXY":   proxyChain,
		"GOSUMDB":   "off",
		"GOFLAGS":   "",
		"GONOSUMDB": "*",
	}
	for key, value := range extra {
		overrides[key] = value
	}
	return commandEnv(overrides)
}

func runTestCommandOutput(t *testing.T, ctx context.Context, dir string, env []string, name string, args ...string) string {
	t.Helper()
	out, err := runTestCommandOutputErr(t, ctx, dir, env, name, args...)
	if err != nil {
		t.Fatalf("%s %s failed: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return out
}

func runTestCommandOutputErr(t *testing.T, ctx context.Context, dir string, env []string, name string, args ...string) (string, error) {
	t.Helper()
	command := exec.CommandContext(ctx, name, args...)
	configureCommandCancellation(command)
	command.Dir = dir
	command.Env = env
	out, err := command.CombinedOutput()
	return string(out), err
}

func snapshotProjectFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	snapshot := make(map[string][]byte)
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		snapshot[filepath.ToSlash(relative)] = data
		return nil
	}); err != nil {
		t.Fatalf("snapshot project: %v", err)
	}
	return snapshot
}

func assertProjectSnapshotEqual(t *testing.T, before, after map[string][]byte, context string) {
	t.Helper()
	for name, beforeData := range before {
		afterData, ok := after[name]
		if !ok {
			t.Errorf("%s: file %s disappeared", context, name)
			continue
		}
		if !bytes.Equal(beforeData, afterData) {
			t.Errorf("%s: file %s changed", context, name)
		}
	}
	for name := range after {
		if _, ok := before[name]; !ok {
			t.Errorf("%s: new file %s appeared", context, name)
		}
	}
}

func runStartAppScenario(
	t *testing.T,
	ctx context.Context,
	projectDir, proxyChain, adminDSN, testURL string,
	baseEnv []string,
) {
	t.Helper()
	const modulePath = "example.com/garden"
	testEnv := starterTestEnv(proxyChain, map[string]string{
		"FRAMEWORK_REQUIRE_POSTGRES":  "1",
		"FRAMEWORK_TEST_DATABASE_URL": adminDSN,
		"FRAMEWORK_REQUIRE_RABBIT":    "",
		"FRAMEWORK_TEST_RABBIT_URL":   "",
	})
	preserved := map[string][]byte{}
	for _, relative := range []string{
		"cmd/server/host_setup.go",
		"cmd/server/host.go",
		"cmd/server/main.go",
		"internal/config/config.go",
		"compose.yaml",
		".github/workflows/ci.yml",
		"Makefile",
		"internal/db/migrations/migrations.go",
	} {
		data, err := os.ReadFile(filepath.Join(projectDir, filepath.FromSlash(relative)))
		if err != nil {
			t.Fatalf("read preserved file %s before startapp: %v", relative, err)
		}
		preserved[relative] = data
	}

	startOutput := runTestCommandOutput(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "startapp", "invoices")
	for _, want := range []string{
		`"example.com/garden/internal/invoices"`,
		`invoicesApp, err := invoices.New(h.pool, invoices.Config{`,
		`return nil, fmt.Errorf("create invoices app: %w", err)`,
		"invoicesApp.Routes(router)",
		"invoicesApp.RegisterTools(mcpServer)",
		"internal/db/migrations/00009_invoices.sql",
	} {
		if !strings.Contains(startOutput, want) {
			t.Errorf("startapp output missing %q:\n%s", want, startOutput)
		}
	}
	for _, required := range []string{
		"internal/invoices/app.go",
		"internal/invoices/internal/domain/domain.go",
		"internal/invoices/internal/store/store.go",
		"internal/invoices/internal/ingress/http.go",
		"internal/invoices/internal/ingress/mcp.go",
		"internal/invoices/internal/ingress/api/api.go",
		"internal/invoices/internal/ingress/api/oapi-codegen.yaml",
		"internal/invoices/internal/ingress/api/api.gen.go",
		"internal/invoices/openapi.yaml",
		"internal/invoices/events/events.go",
		"internal/invoices/invoices_test.go",
		"internal/db/migrations/00009_invoices.sql",
	} {
		if _, err := os.Stat(filepath.Join(projectDir, filepath.FromSlash(required))); err != nil {
			t.Errorf("startapp did not create %s: %v", required, err)
		}
	}
	for relative, before := range preserved {
		after, err := os.ReadFile(filepath.Join(projectDir, filepath.FromSlash(relative)))
		if err != nil {
			t.Fatalf("read preserved file %s after startapp: %v", relative, err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("startapp modified hand-written file %s", relative)
		}
	}

	// The blank app must construct, register with the host routers and expose
	// no HTTP operations or MCP tools.
	runTestCommand(t, ctx, projectDir, testEnv, "go", "test", "-race", "-count=1", "./internal/invoices")
	listed := runTestCommandOutput(t, ctx, projectDir, baseEnv, "go", "list", "./...")
	if !strings.Contains(listed, modulePath+"/internal/invoices") {
		t.Fatalf("go list ./... did not include invoices package:\n%s", listed)
	}

	blankAPI, err := os.ReadFile(filepath.Join(projectDir, "internal/invoices/internal/ingress/api/api.gen.go"))
	if err != nil {
		t.Fatalf("read blank app bindings: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "generate", "./internal/invoices/internal/ingress/api")
	regeneratedBlank, err := os.ReadFile(filepath.Join(projectDir, "internal/invoices/internal/ingress/api/api.gen.go"))
	if err != nil {
		t.Fatalf("read regenerated blank app bindings: %v", err)
	}
	if !bytes.Equal(blankAPI, regeneratedBlank) {
		t.Fatal("regenerating blank app OpenAPI bindings changed api.gen.go")
	}

	migrationPath := filepath.Join(projectDir, "internal", "db", "migrations", "00009_invoices.sql")
	filledMigration := `-- +goose Up
CREATE TABLE invoices (
    id text PRIMARY KEY,
    customer text NOT NULL
);

INSERT INTO invoices (id, customer) VALUES ('inv-1', 'garden customer');

-- +goose Down
DROP TABLE invoices;
`
	if err := os.WriteFile(migrationPath, []byte(filledMigration), 0o644); err != nil {
		t.Fatalf("fill invoices migration: %v", err)
	}
	openapiYAML := `openapi: 3.0.3
info:
  title: App API
  version: 0.1.0
paths:
  /v1/invoice:
    get:
      operationId: getInvoice
      responses:
        "200":
          description: Invoice
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Invoice'
        "404":
          description: Not found
components:
  schemas:
    Invoice:
      type: object
      required: [id, customer]
      properties:
        id:
          type: string
        customer:
          type: string
`
	if err := os.WriteFile(filepath.Join(projectDir, "internal", "invoices", "openapi.yaml"), []byte(openapiYAML), 0o644); err != nil {
		t.Fatalf("write invoices OpenAPI contract: %v", err)
	}
	domainCode := `package domain

import (
	"context"
	"errors"
	"fmt"
)

var ErrInvoiceNotFound = errors.New("invoice not found")

type Invoice struct {
	ID       string
	Customer string
}

type Repository interface {
	Invoice(ctx context.Context) (Invoice, error)
}

type Service struct {
	repo Repository
}

func New(repo Repository) *Service {
	return &Service{repo: repo}
}

func (s *Service) Invoice(ctx context.Context) (Invoice, error) {
	invoice, err := s.repo.Invoice(ctx)
	if err != nil {
		return Invoice{}, fmt.Errorf("invoices: invoice: %w", err)
	}
	return invoice, nil
}
`
	storeCode := `package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/garden/internal/invoices/internal/domain"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) Invoice(ctx context.Context) (domain.Invoice, error) {
	var invoice domain.Invoice
	err := s.pool.QueryRow(ctx, "SELECT id, customer FROM invoices ORDER BY id LIMIT 1").Scan(&invoice.ID, &invoice.Customer)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Invoice{}, fmt.Errorf("invoice: %w", domain.ErrInvoiceNotFound)
	}
	if err != nil {
		return domain.Invoice{}, fmt.Errorf("query invoice: %w", err)
	}
	return invoice, nil
}
`
	httpCode := `package ingress

import (
	"context"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"example.com/garden/internal/invoices/internal/domain"
	"example.com/garden/internal/invoices/internal/ingress/api"
)

type Config struct {
	Credentials func(http.Handler) http.Handler
}

type HTTP struct {
	service     *domain.Service
	credentials func(http.Handler) http.Handler
}

func New(service *domain.Service, cfg Config) (*HTTP, error) {
	if service == nil {
		return nil, errors.New("invoices ingress: nil domain service")
	}
	return &HTTP{service: service, credentials: cfg.Credentials}, nil
}

func (h *HTTP) Routes(router chi.Router) {
	strict := api.NewStrictHandler(h, nil)
	api.HandlerWithOptions(strict, api.ChiServerOptions{BaseRouter: router})
}

func (h *HTTP) GetInvoice(ctx context.Context, _ api.GetInvoiceRequestObject) (api.GetInvoiceResponseObject, error) {
	invoice, err := h.service.Invoice(ctx)
	if errors.Is(err, domain.ErrInvoiceNotFound) {
		return api.GetInvoice404Response{}, nil
	}
	if err != nil {
		return nil, err
	}
	return api.GetInvoice200JSONResponse{Id: invoice.ID, Customer: invoice.Customer}, nil
}
`
	mcpCode := `package ingress

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"example.com/garden/internal/invoices/internal/domain"
)

const invoiceOutputSchema = ` + "`" + `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "id": {"type": "string"},
    "customer": {"type": "string"}
  },
  "required": ["id", "customer"],
  "additionalProperties": false
}` + "`" + `

type getInvoiceInput struct{}

type invoiceOutput struct {
	ID       string ` + "`" + `json:"id"` + "`" + `
	Customer string ` + "`" + `json:"customer"` + "`" + `
}

func (h *HTTP) RegisterTools(server *mcp.Server) {
	if server == nil {
		return
	}
	tool := &mcp.Tool{
		Name:         "get_invoice",
		Title:        "Get invoice",
		Description:  "Return the seeded invoice row.",
		InputSchema:  json.RawMessage(` + "`" + `{"type":"object","properties":{},"additionalProperties":false}` + "`" + `),
		OutputSchema: json.RawMessage(invoiceOutputSchema),
	}
	mcp.AddTool(server, tool, h.getInvoiceTool)
}

func (h *HTTP) getInvoiceTool(ctx context.Context, _ *mcp.CallToolRequest, _ getInvoiceInput) (*mcp.CallToolResult, invoiceOutput, error) {
	invoice, err := h.service.Invoice(ctx)
	if errors.Is(err, domain.ErrInvoiceNotFound) {
		return nil, invoiceOutput{}, errors.New("invoice not found")
	}
	if err != nil {
		return nil, invoiceOutput{}, errors.New("invoice unavailable")
	}
	return nil, invoiceOutput{ID: invoice.ID, Customer: invoice.Customer}, nil
}
`
	testCode := `package invoices

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"example.com/garden/internal/db/migrations"
	"github.com/JakeWritesCode/framework/apptest"
)

type fixture struct {
	app *App
}

func withInvoices(t *testing.T, fn func(*fixture)) {
	t.Helper()
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		app, err := New(db.Pool, Config{})
		if err != nil {
			t.Fatalf("new invoices app: %v", err)
		}
		fn(&fixture{app: app})
	})
}

func TestInvoiceHTTPAndMCPReturnSameRow(t *testing.T) {
	withInvoices(t, func(f *fixture) {
		router := chi.NewRouter()
		f.app.Routes(router)
		request := httptest.NewRequest(http.MethodGet, "/v1/invoice", nil)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("HTTP status = %d, body = %s", response.Code, response.Body.String())
		}
		var httpInvoice struct {
			ID       string ` + "`" + `json:"id"` + "`" + `
			Customer string ` + "`" + `json:"customer"` + "`" + `
		}
		if err := json.Unmarshal(response.Body.Bytes(), &httpInvoice); err != nil {
			t.Fatalf("decode HTTP invoice: %v", err)
		}
		if httpInvoice.ID == "" || httpInvoice.Customer != "garden customer" {
			t.Fatalf("HTTP invoice = %+v, want seeded row", httpInvoice)
		}

		server := mcp.NewServer(&mcp.Implementation{Name: "invoices-test", Version: "test"}, nil)
		f.app.RegisterTools(server)
		ctx := context.Background()
		serverTransport, clientTransport := mcp.NewInMemoryTransports()
		serverSession, err := server.Connect(ctx, serverTransport, nil)
		if err != nil {
			t.Fatalf("connect MCP server: %v", err)
		}
		defer func() { _ = serverSession.Close() }()
		client := mcp.NewClient(&mcp.Implementation{Name: "invoices-test-client", Version: "test"}, nil)
		clientSession, err := client.Connect(ctx, clientTransport, nil)
		if err != nil {
			t.Fatalf("connect MCP client: %v", err)
		}
		defer func() { _ = clientSession.Close() }()
		result, err := clientSession.CallTool(ctx, &mcp.CallToolParams{Name: "get_invoice"})
		if err != nil {
			t.Fatalf("call get_invoice: %v", err)
		}
		if result.IsError {
			t.Fatalf("get_invoice returned tool error: %v", result.Content)
		}
		data, err := json.Marshal(result.StructuredContent)
		if err != nil {
			t.Fatalf("encode MCP invoice: %v", err)
		}
		var mcpInvoice struct {
			ID       string ` + "`" + `json:"id"` + "`" + `
			Customer string ` + "`" + `json:"customer"` + "`" + `
		}
		if err := json.Unmarshal(data, &mcpInvoice); err != nil {
			t.Fatalf("decode MCP invoice: %v", err)
		}
		if mcpInvoice != httpInvoice {
			t.Fatalf("MCP invoice %+v != HTTP invoice %+v", mcpInvoice, httpInvoice)
		}
	})
}
`
	for relative, content := range map[string]string{
		"internal/invoices/internal/domain/domain.go": domainCode,
		"internal/invoices/internal/store/store.go":   storeCode,
		"internal/invoices/internal/ingress/http.go":  httpCode,
		"internal/invoices/internal/ingress/mcp.go":   mcpCode,
		"internal/invoices/invoices_test.go":          testCode,
	} {
		if err := os.WriteFile(filepath.Join(projectDir, filepath.FromSlash(relative)), []byte(content), 0o644); err != nil {
			t.Fatalf("write invoice implementation %s: %v", relative, err)
		}
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "generate", "./internal/invoices/internal/ingress/api")
	patchHostForInvoices(t, ctx, projectDir, modulePath, startOutput, baseEnv)

	runTestCommand(t, ctx, projectDir, starterTestEnv(proxyChain, map[string]string{
		"DATABASE_URL": testURL,
	}), "go", "run", "./cmd/server", "migrate")
	migrationConn, err := pgx.Connect(ctx, testURL)
	if err != nil {
		t.Fatalf("connect migrated project database: %v", err)
	}
	defer func() { _ = migrationConn.Close(context.Background()) }()
	var invoiceCustomer string
	if err := migrationConn.QueryRow(ctx, "SELECT customer FROM invoices WHERE id = 'inv-1'").Scan(&invoiceCustomer); err != nil {
		t.Fatalf("read migrated invoice row: %v", err)
	}
	if invoiceCustomer != "garden customer" {
		t.Fatalf("migrated invoice customer = %q", invoiceCustomer)
	}
	var schemaVersion int64
	if err := migrationConn.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version WHERE is_applied").Scan(&schemaVersion); err != nil {
		t.Fatalf("read schema version after startapp migration: %v", err)
	}
	if schemaVersion != 9 {
		t.Fatalf("schema version after invoices migration = %d, want 9", schemaVersion)
	}

	runTestCommand(t, ctx, projectDir, testEnv, "go", "test", "-race", "-count=1", "./...")
	invoiceTestOutput := runTestCommandOutput(t, ctx, projectDir, testEnv, "go", "test", "-race", "-count=1", "-run", "TestInvoiceHTTPAndMCPReturnSameRow", "./internal/invoices")
	if !strings.Contains(invoiceTestOutput, "ok") {
		t.Fatalf("invoice HTTP/MCP test did not pass:\n%s", invoiceTestOutput)
	}

	// A custom workflow survives a later startapp byte for byte.
	customWorkflow := []byte("# custom project workflow\nname: Custom\non: workflow_dispatch\npermissions:\n  contents: read\njobs:\n  noop:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo custom\n")
	workflowPath := filepath.Join(projectDir, ".github", "workflows", "ci.yml")
	if err := os.WriteFile(workflowPath, customWorkflow, 0o644); err != nil {
		t.Fatalf("write custom workflow: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "startapp", "receipts")
	afterCustomWorkflow, err := os.ReadFile(workflowPath)
	if err != nil {
		t.Fatalf("read custom workflow after startapp: %v", err)
	}
	if !bytes.Equal(afterCustomWorkflow, customWorkflow) {
		t.Fatalf("startapp modified custom workflow:\n%s", afterCustomWorkflow)
	}

	beforeConflicts := snapshotProjectFiles(t, projectDir)
	for _, invalidName := range []string{"../escape", "Invoices", "func", "foo/bar", "main", "vendor", "internal", "testdata"} {
		output, err := runTestCommandOutputErr(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "startapp", invalidName)
		if err == nil {
			t.Fatalf("startapp %q succeeded, want error:\n%s", invalidName, output)
		}
		assertProjectSnapshotEqual(t, beforeConflicts, snapshotProjectFiles(t, projectDir), "invalid startapp "+invalidName)
	}
	for _, collidingName := range []string{"invoices", "users"} {
		output, err := runTestCommandOutputErr(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "startapp", collidingName)
		if err == nil {
			t.Fatalf("startapp %q succeeded despite collision:\n%s", collidingName, output)
		}
		if !strings.Contains(output, "already exists") {
			t.Fatalf("startapp %q collision output = %s", collidingName, output)
		}
		assertProjectSnapshotEqual(t, beforeConflicts, snapshotProjectFiles(t, projectDir), "colliding startapp "+collidingName)
	}
}

func patchHostForInvoices(t *testing.T, ctx context.Context, projectDir, modulePath, wiring string, baseEnv []string) {
	t.Helper()
	importLine := wiringSection(t, wiring, "Imports in cmd/server/host_setup.go:")
	construction := wiringSection(t, wiring, "Construction in buildRouter, after usersApp accounts are wired:")
	httpLine := wiringSection(t, wiring, "HTTP in buildRouter, after usersApp.Routes(router):")
	mcpLine := wiringSection(t, wiring, "MCP in buildRouter, after usersApp.RegisterTools(mcpServer):")
	path := filepath.Join(projectDir, "cmd", "server", "host_setup.go")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read host_setup.go for wiring: %v", err)
	}
	content := string(data)
	replacements := []struct {
		old string
		new string
	}{
		{
			old: "\t\"" + modulePath + "/internal/users\"\n",
			new: "\t" + importLine + "\n\t\"" + modulePath + "/internal/users\"\n",
		},
		{
			old: "\tservices.Access.SetAccounts(usersApp.Accounts())\n",
			new: "\tservices.Access.SetAccounts(usersApp.Accounts())\n\n" + indentBlock(construction, "\t") + "\n",
		},
		{
			old: "\tusersApp.Routes(router)\n",
			new: "\tusersApp.Routes(router)\n\t" + httpLine + "\n",
		},
		{
			old: "\tusersApp.RegisterTools(mcpServer)\n",
			new: "\tusersApp.RegisterTools(mcpServer)\n\t" + mcpLine + "\n",
		},
	}
	for _, replacement := range replacements {
		if !strings.Contains(content, replacement.old) {
			t.Fatalf("host_setup.go wiring anchor not found:\n%s", replacement.old)
		}
		content = strings.Replace(content, replacement.old, replacement.new, 1)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write wired host_setup.go: %v", err)
	}
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "fmt", "./cmd/server")
}

func wiringSection(t *testing.T, wiring, heading string) string {
	t.Helper()
	lines := strings.Split(wiring, "\n")
	for index, line := range lines {
		if line != heading {
			continue
		}
		var block []string
		for _, codeLine := range lines[index+1:] {
			if strings.TrimSpace(codeLine) == "" {
				break
			}
			if strings.HasPrefix(codeLine, "  ") {
				block = append(block, strings.TrimPrefix(codeLine, "  "))
			} else {
				block = append(block, codeLine)
			}
		}
		if len(block) == 0 {
			t.Fatalf("wiring section %q was empty:\n%s", heading, wiring)
		}
		return strings.Join(block, "\n")
	}
	t.Fatalf("wiring section %q not found:\n%s", heading, wiring)
	return ""
}

func indentBlock(block, prefix string) string {
	lines := strings.Split(block, "\n")
	for index, line := range lines {
		if line != "" {
			lines[index] = prefix + line
		}
	}
	return strings.Join(lines, "\n")
}

func TestMigrationReadinessAndMigrationPackageContract(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_STARTER") != "1" {
		t.Skip("FRAMEWORK_TEST_STARTER is not set; run make test-starter")
	}
	adminDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if adminDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("FRAMEWORK_TEST_DATABASE_URL is not set; run make test-starter")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	proxyDir := t.TempDir()
	candidateVersion := "v0.1.0-test." + randomSuffix(t)
	writeCandidateProxy(t, repoRoot, proxyDir, candidateVersion)
	proxyChain, err := localProxyChain(proxyDir)
	if err != nil {
		t.Fatalf("build local proxy chain: %v", err)
	}
	baseEnv := starterTestEnv(proxyChain, nil)
	candidatePath := filepath.Join(t.TempDir(), "framework")
	runTestCommand(t, ctx, repoRoot, commandEnv(map[string]string{"GOWORK": "off"}), "go", "build", "-o", candidatePath, "./cmd/framework")

	// Standalone blank orders app gets a helper requiring only its allocated
	// migration version and no unrelated tables.
	ordersDir, err := os.MkdirTemp("", "framework-orders-standalone-")
	if err != nil {
		t.Fatalf("create orders directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(ordersDir) })
	runTestCommand(t, ctx, ordersDir, baseEnv, "go", "mod", "init", "example.com/orders")
	runTestCommand(t, ctx, ordersDir, baseEnv, candidatePath, "startapp", "orders")
	ordersHelper, err := os.ReadFile(filepath.Join(ordersDir, "internal", "db", "migrations", "migrations.go"))
	if err != nil {
		t.Fatalf("read orders migration helper: %v", err)
	}
	if !strings.Contains(string(ordersHelper), "const RequiredVersion int64 = 1") {
		t.Fatalf("orders helper has wrong required version:\n%s", ordersHelper)
	}
	if strings.Contains(string(ordersHelper), "profiles") || strings.Contains(string(ordersHelper), "sessions") {
		t.Fatalf("orders helper inherited users table requirements:\n%s", ordersHelper)
	}
	writeCheckMigrationsCommand(t, ordersDir, "example.com/orders")
	ordersDSN := createScratchDatabase(t, ctx, adminDSN, "orders")
	ordersEnv := starterTestEnv(proxyChain, map[string]string{"DATABASE_URL": ordersDSN})
	if output, err := runTestCommandOutputErr(t, ctx, ordersDir, ordersEnv, "go", "run", "./cmd/checkmigrations", "ready"); err == nil {
		t.Fatalf("orders readiness passed before migrating:\n%s", output)
	}
	runTestCommand(t, ctx, ordersDir, ordersEnv, "go", "run", "./cmd/checkmigrations", "up")
	if output := runTestCommandOutput(t, ctx, ordersDir, ordersEnv, "go", "run", "./cmd/checkmigrations", "ready"); !strings.Contains(output, "ready") {
		t.Fatalf("orders readiness after migrate = %q", output)
	}

	// Adding users after an existing version 6 derives version 14 and all
	// users table requirements.
	existingDir, err := os.MkdirTemp("", "framework-existing6-")
	if err != nil {
		t.Fatalf("create existing6 directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(existingDir) })
	runTestCommand(t, ctx, existingDir, baseEnv, "go", "mod", "init", "example.com/existing6")
	existingMigrations := filepath.Join(existingDir, "internal", "db", "migrations")
	if err := os.MkdirAll(existingMigrations, 0o755); err != nil {
		t.Fatalf("create existing6 migrations dir: %v", err)
	}
	existingMigration := `-- +goose Up
CREATE TABLE legacy_notes (
    id serial PRIMARY KEY,
    body text NOT NULL
);

-- +goose Down
DROP TABLE legacy_notes;
`
	if err := os.WriteFile(filepath.Join(existingMigrations, "00006_existing.sql"), []byte(existingMigration), 0o644); err != nil {
		t.Fatalf("write existing version 6 migration: %v", err)
	}
	runTestCommand(t, ctx, existingDir, baseEnv, candidatePath, "add", "users")
	existingHelper, err := os.ReadFile(filepath.Join(existingMigrations, "migrations.go"))
	if err != nil {
		t.Fatalf("read existing6 migration helper: %v", err)
	}
	for _, want := range []string{
		"const RequiredVersion int64 = 14",
		"to_regclass('profiles') IS NOT NULL",
		"to_regclass('identity_bindings') IS NOT NULL",
		"to_regclass('sessions') IS NOT NULL",
		"to_regclass('outbox_events') IS NOT NULL",
		"to_regclass('progress') IS NOT NULL",
	} {
		if !strings.Contains(string(existingHelper), want) {
			t.Errorf("existing6 helper missing %q:\n%s", want, existingHelper)
		}
	}
	for _, migrationName := range []string{
		"00007_users.sql", "00008_sessions.sql", "00009_outbox.sql",
		"00010_progress.sql", "00011_outbox_transport_retries.sql", "00012_river.sql",
		"00013_user_exports.sql",
		"00014_user_export_failed.sql",
	} {
		if _, err := os.Stat(filepath.Join(existingMigrations, migrationName)); err != nil {
			t.Errorf("existing6 missing allocated migration %s: %v", migrationName, err)
		}
	}
	writeCheckMigrationsCommand(t, existingDir, "example.com/existing6")
	existingDSN := createScratchDatabase(t, ctx, adminDSN, "existing6")
	existingEnv := starterTestEnv(proxyChain, map[string]string{"DATABASE_URL": existingDSN})
	if output, err := runTestCommandOutputErr(t, ctx, existingDir, existingEnv, "go", "run", "./cmd/checkmigrations", "ready"); err == nil {
		t.Fatalf("existing6 readiness passed before migrating:\n%s", output)
	}
	runTestCommand(t, ctx, existingDir, existingEnv, "go", "run", "./cmd/checkmigrations", "up")
	runTestCommand(t, ctx, existingDir, existingEnv, "go", "run", "./cmd/checkmigrations", "ready")
	conn, err := pgx.Connect(ctx, existingDSN)
	if err != nil {
		t.Fatalf("connect existing6 database: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var version int64
	if err := conn.QueryRow(ctx, "SELECT max(version_id) FROM goose_db_version WHERE is_applied").Scan(&version); err != nil {
		t.Fatalf("read existing6 schema version: %v", err)
	}
	if version != 14 {
		t.Fatalf("existing6 schema version = %d, want 14", version)
	}
	var legacyExists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('legacy_notes') IS NOT NULL").Scan(&legacyExists); err != nil {
		t.Fatalf("check legacy table: %v", err)
	}
	if !legacyExists {
		t.Fatal("existing version 6 migration was not applied")
	}

	// An incompatible package is rejected before modifying anything.
	incompatibleDir, err := os.MkdirTemp("", "framework-incompatible-")
	if err != nil {
		t.Fatalf("create incompatible directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(incompatibleDir) })
	runTestCommand(t, ctx, incompatibleDir, baseEnv, "go", "mod", "init", "example.com/incompatible")
	incompatibleMigrations := filepath.Join(incompatibleDir, "internal", "db", "migrations")
	if err := os.MkdirAll(incompatibleMigrations, 0o755); err != nil {
		t.Fatalf("create incompatible migrations dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(incompatibleMigrations, "migrations.go"), []byte("package migrations\n"), 0o644); err != nil {
		t.Fatalf("write incompatible migration helper: %v", err)
	}
	incompatibleBefore := snapshotProjectFiles(t, incompatibleDir)
	for _, command := range [][]string{{"add", "users"}, {"startapp", "orders"}} {
		output, err := runTestCommandOutputErr(t, ctx, incompatibleDir, baseEnv, candidatePath, command...)
		if err == nil {
			t.Fatalf("%v succeeded with incompatible migrations package:\n%s", command, output)
		}
		if !strings.Contains(output, "missing required exports") {
			t.Fatalf("%v error did not explain incompatible package:\n%s", command, output)
		}
		assertProjectSnapshotEqual(t, incompatibleBefore, snapshotProjectFiles(t, incompatibleDir), "incompatible "+strings.Join(command, " "))
	}

	// A compatible helper in another filename is preserved and compiles the
	// generated app tests.
	compatibleDir, err := os.MkdirTemp("", "framework-compatible-")
	if err != nil {
		t.Fatalf("create compatible directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(compatibleDir) })
	runTestCommand(t, ctx, compatibleDir, baseEnv, "go", "mod", "init", "example.com/compatible")
	compatibleMigrations := filepath.Join(compatibleDir, "internal", "db", "migrations")
	if err := os.MkdirAll(compatibleMigrations, 0o755); err != nil {
		t.Fatalf("create compatible migrations dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(compatibleMigrations, "00001_existing.sql"), []byte("-- +goose Up\nSELECT 1;\n\n-- +goose Down\nSELECT 1;\n"), 0o644); err != nil {
		t.Fatalf("write compatible existing migration: %v", err)
	}
	compatibleHelper := `package migrations

import (
	"context"
	"embed"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JakeWritesCode/framework/postgres"
)

//go:embed *.sql
var Files embed.FS

func Up(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.Migrate(ctx, pool, Files)
}

func Ready(context.Context, *pgxpool.Pool) error {
	return nil
}
`
	helperPath := filepath.Join(compatibleMigrations, "helper.go")
	if err := os.WriteFile(helperPath, []byte(compatibleHelper), 0o644); err != nil {
		t.Fatalf("write compatible migration helper: %v", err)
	}
	runTestCommand(t, ctx, compatibleDir, baseEnv, candidatePath, "add", "users")
	if _, err := os.Stat(filepath.Join(compatibleMigrations, "migrations.go")); !os.IsNotExist(err) {
		t.Fatalf("add users replaced compatible helper with migrations.go: %v", err)
	}
	helperAfter, err := os.ReadFile(helperPath)
	if err != nil {
		t.Fatalf("read compatible helper after add users: %v", err)
	}
	if string(helperAfter) != compatibleHelper {
		t.Fatal("compatible helper in another file was modified")
	}
	runTestCommand(t, ctx, compatibleDir, baseEnv, "go", "test", "-run", "^$", "./...")
}

func createScratchDatabase(t *testing.T, ctx context.Context, adminDSN, prefix string) string {
	t.Helper()
	adminConn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	t.Cleanup(func() { _ = adminConn.Close(context.Background()) })
	name := prefix + "_" + randomSuffix(t)
	if _, err := adminConn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create scratch database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminConn.Exec(context.Background(),
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
			name)
		_, _ = adminConn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize())
	})
	parsed, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse admin DSN: %v", err)
	}
	parsed.Path = "/" + name
	return parsed.String()
}

func writeCheckMigrationsCommand(t *testing.T, projectDir, modulePath string) {
	t.Helper()
	path := filepath.Join(projectDir, "cmd", "checkmigrations", "main.go")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create checkmigrations dir: %v", err)
	}
	code := `package main

import (
	"context"
	"fmt"
	"os"

	"` + modulePath + `/internal/db/migrations"
	"github.com/JakeWritesCode/framework/postgres"
)

func main() {
	ctx := context.Background()
	pool, err := postgres.Open(ctx, postgres.Config{URL: os.Getenv("DATABASE_URL")})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer pool.Close()
	switch len(os.Args) {
	case 2:
		switch os.Args[1] {
		case "up":
			err = migrations.Up(ctx, pool)
		case "ready":
			err = migrations.Ready(ctx, pool)
		default:
			err = fmt.Errorf("unknown command")
		}
	default:
		err = fmt.Errorf("usage: checkmigrations up|ready")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("ready")
}
`
	if err := os.WriteFile(path, []byte(code), 0o644); err != nil {
		t.Fatalf("write checkmigrations command: %v", err)
	}
}

type generatedProcess struct {
	t       *testing.T
	name    string
	cmd     *exec.Cmd
	logFile *os.File
	logPath string
	waitCh  chan error
	stopped bool
}

func startGeneratedProcess(
	t *testing.T,
	projectDir, binary, subcommand string,
	env []string,
	name string,
) *generatedProcess {
	t.Helper()
	logFile, err := os.CreateTemp(t.TempDir(), name+"-*.log")
	if err != nil {
		t.Fatalf("create %s log: %v", name, err)
	}
	cmd := exec.Command(binary, subcommand)
	cmd.Dir = projectDir
	cmd.Env = env
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	process := &generatedProcess{
		t:       t,
		name:    name,
		cmd:     cmd,
		logFile: logFile,
		logPath: logFile.Name(),
		waitCh:  make(chan error, 1),
	}
	go func() { process.waitCh <- cmd.Wait() }()
	t.Cleanup(func() {
		if process.stopped {
			return
		}
		_ = cmd.Process.Kill()
		select {
		case <-process.waitCh:
		case <-time.After(3 * time.Second):
		}
		_ = logFile.Close()
	})
	return process
}

func (p *generatedProcess) stop() error {
	p.t.Helper()
	if p.stopped {
		return nil
	}
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("signal %s: %w", p.name, err)
	}
	select {
	case err := <-p.waitCh:
		p.stopped = true
		_ = p.logFile.Close()
		return err
	case <-time.After(8 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.waitCh
		p.stopped = true
		_ = p.logFile.Close()
		return fmt.Errorf("%s did not stop after SIGTERM", p.name)
	}
}

func (p *generatedProcess) logs() []map[string]any {
	records, err := readGeneratedLogFile(p.logPath)
	if err != nil {
		p.t.Fatalf("read %s log: %v", p.name, err)
	}
	return records
}

func readGeneratedLogFile(path string) ([]map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var records []map[string]any
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			// A concurrent writer may be in the middle of a line.
			continue
		}
		records = append(records, record)
	}
	return records, nil
}

func waitForIntegration(t *testing.T, description string, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release loopback port: %v", err)
	}
	return addr
}

func findGeneratedLog(records []map[string]any, match func(map[string]any) bool) map[string]any {
	for _, record := range records {
		if match(record) {
			return record
		}
	}
	return nil
}

func runProcessSplitScenario(t *testing.T, ctx context.Context, projectDir string, baseEnv []string, testURL, rabbitURL string) {
	t.Helper()
	provider := authtest.New("g15-web", "g15-web-secret")
	t.Cleanup(provider.Close)
	suffix := randomSuffix(t)
	exchange := "g15.events." + suffix
	queue := "progress.users.deleted." + suffix
	apiAudience := "https://api.g15.test/v1"
	mcpResource := "https://mcp.g15.test/mcp"
	correlationID := "g15-delete-" + suffix
	serviceName := "g15-service"
	deleteUserID := "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"

	binary := filepath.Join(t.TempDir(), "server")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/server")
	build.Dir = projectDir
	build.Env = baseEnv
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build generated server: %v\n%s", err, output)
	}

	apiAddr := freeLoopbackAddr(t)
	apiAdminAddr := freeLoopbackAddr(t)
	apiEnv := commandEnv(map[string]string{
		"PATH":                     os.Getenv("PATH"),
		"DATABASE_URL":             testURL,
		"API_DATABASE_MAX_CONNS":   "3",
		"HTTP_ADDR":                apiAddr,
		"ADMIN_ADDR":               apiAdminAddr,
		"API_AUDIENCE":             apiAudience,
		"API_ALLOWED_CLIENTS":      "g15-api-client",
		"MCP_ISSUER":               provider.Issuer,
		"MCP_RESOURCE":             mcpResource,
		"MCP_ALLOWED_CLIENTS":      "g15-mcp-client",
		"AUTH_ISSUER":              provider.Issuer,
		"AUTH_CLIENT_ID":           provider.ClientID,
		"AUTH_CLIENT_SECRET":       provider.ClientSecret,
		"AUTH_REDIRECT_URL":        "http://127.0.0.1/auth/callback",
		"AUTH_LOGOUT_REDIRECT_URL": "http://127.0.0.1/",
		"AUTH_COOKIE_SECURE":       "false",
		"AUTH_HTTP_TIMEOUT":        "2s",
		"RABBIT_URL":               rabbitURL,
		"RABBIT_EXCHANGE":          exchange,
		"RABBIT_EXPECTED_BINDINGS": queue + ":users.deleted.v1",
		"OUTBOX_RELAY_INTERVAL":    "50ms",
		"OUTBOX_BASE_BACKOFF":      "50ms",
		"OUTBOX_MAX_BACKOFF":       "200ms",
		"OUTBOX_PUBLISH_TIMEOUT":   "2s",
		"SHUTDOWN_TIMEOUT":         "5s",
		"SERVICE_NAME":             serviceName,
		"APP_VERSION":              "g15",
		"ENVIRONMENT":              "test",
		"LOG_LEVEL":                "info",
		"LOG_FORMAT":               "json",
	})
	api := startGeneratedProcess(t, projectDir, binary, "serve", apiEnv, "api")
	client := &http.Client{Timeout: 3 * time.Second}

	idleAdminAddr := freeLoopbackAddr(t)
	idleWorkerEnv := commandEnv(map[string]string{
		"PATH":                      os.Getenv("PATH"),
		"DATABASE_URL":              testURL,
		"WORKER_DATABASE_MAX_CONNS": "2",
		"WORKER_ADMIN_ADDR":         idleAdminAddr,
		"SHUTDOWN_TIMEOUT":          "5s",
		"SERVICE_NAME":              serviceName,
		"APP_VERSION":               "g15",
		"ENVIRONMENT":               "test",
		"LOG_LEVEL":                 "info",
		"LOG_FORMAT":                "json",
	})
	idleWorker := startGeneratedProcess(t, projectDir, binary, "worker", idleWorkerEnv, "idle-worker")
	waitForIntegration(t, "idle worker healthy without Rabbit or OIDC", 10*time.Second, func() bool {
		for _, path := range []string{"/healthz", "/readyz"} {
			resp, err := client.Get("http://" + idleAdminAddr + path)
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return false
			}
		}
		return true
	})
	if err := idleWorker.stop(); err != nil {
		t.Fatalf("stop idle worker: %v", err)
	}

	workerAdminAddr := freeLoopbackAddr(t)
	workerEnv := commandEnv(map[string]string{
		"PATH":                      os.Getenv("PATH"),
		"DATABASE_URL":              testURL,
		"WORKER_DATABASE_MAX_CONNS": "2",
		"WORKER_ADMIN_ADDR":         workerAdminAddr,
		"RABBIT_URL":                rabbitURL,
		"RABBIT_EXCHANGE":           exchange,
		"PROGRESS_QUEUE":            queue,
		"SHUTDOWN_TIMEOUT":          "5s",
		"SERVICE_NAME":              serviceName,
		"APP_VERSION":               "g15",
		"ENVIRONMENT":               "test",
		"LOG_LEVEL":                 "info",
		"LOG_FORMAT":                "json",
	})
	worker := startGeneratedProcess(t, projectDir, binary, "worker", workerEnv, "worker")

	waitForIntegration(t, "API ready", 10*time.Second, func() bool {
		resp, err := client.Get("http://" + apiAddr + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	waitForIntegration(t, "worker admin ready", 10*time.Second, func() bool {
		resp, err := client.Get("http://" + workerAdminAddr + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	waitForIntegration(t, "worker subscription registered", 10*time.Second, func() bool {
		return findGeneratedLog(worker.logs(), func(record map[string]any) bool {
			return record["msg"] == "worker starting" &&
				record["role"] == "worker" &&
				record["subscriptions"] == float64(1)
		}) != nil && findGeneratedLog(worker.logs(), func(record map[string]any) bool {
			return record["msg"] == "worker listener started" &&
				record["role"] == "worker" &&
				record["queue"] == queue
		}) != nil
	})

	workerMetricsResp, err := client.Get("http://" + workerAdminAddr + "/metrics")
	if err != nil {
		t.Fatalf("scrape worker metrics: %v", err)
	}
	workerMetricsBody, _ := io.ReadAll(workerMetricsResp.Body)
	_ = workerMetricsResp.Body.Close()
	workerMetrics := string(workerMetricsBody)
	if !strings.Contains(workerMetrics, "framework_postgres_max_connections{name=\"default\"} 2") {
		t.Fatalf("worker metrics missing configured pool limit:\n%s", workerMetrics)
	}
	if strings.Contains(workerMetrics, "framework_http_requests_total") {
		t.Fatalf("worker metrics include API HTTP instruments:\n%s", workerMetrics)
	}
	apiMetricsResp, err := client.Get("http://" + apiAdminAddr + "/metrics")
	if err != nil {
		t.Fatalf("scrape API metrics: %v", err)
	}
	apiMetricsBody, _ := io.ReadAll(apiMetricsResp.Body)
	_ = apiMetricsResp.Body.Close()
	if !strings.Contains(string(apiMetricsBody), "framework_http_requests_total") {
		t.Fatalf("API metrics missing HTTP instruments:\n%s", apiMetricsBody)
	}

	conn, err := pgx.Connect(ctx, testURL)
	if err != nil {
		t.Fatalf("connect generated project database: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx,
		"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Grace Hopper')",
		deleteUserID,
	); err != nil {
		t.Fatalf("seed profile: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
		provider.Issuer, "g15-subject", deleteUserID,
	); err != nil {
		t.Fatalf("seed binding: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 99)",
		deleteUserID,
	); err != nil {
		t.Fatalf("seed progress: %v", err)
	}

	// Stop the worker after its queue is bound. The durable queue keeps the
	// event until the worker restarts.
	if err := worker.stop(); err != nil {
		t.Fatalf("stop worker after queue bound: %v", err)
	}

	token := provider.MintAccessToken(
		"g15-subject",
		"g15-api-client",
		apiAudience,
		[]string{identity.APIScopeProfileWrite},
		time.Now().Add(time.Hour),
	)
	deleteReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://"+apiAddr+"/v1/users/me", nil)
	if err != nil {
		t.Fatalf("build delete request: %v", err)
	}
	deleteReq.Header.Set("Authorization", "Bearer "+token)
	deleteReq.Header.Set(telemetry.RequestIDHeader, correlationID)
	deleteResp, err := client.Do(deleteReq)
	if err != nil {
		t.Fatalf("delete user over HTTP: %v", err)
	}
	deleteBody, _ := io.ReadAll(deleteResp.Body)
	_ = deleteResp.Body.Close()
	if deleteResp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status = %d, body = %s", deleteResp.StatusCode, deleteBody)
	}
	if got := deleteResp.Header.Get(telemetry.RequestIDHeader); got != correlationID {
		t.Fatalf("delete response request ID = %q, want %q", got, correlationID)
	}

	waitForIntegration(t, "outbox event published to durable queue", 10*time.Second, func() bool {
		var status string
		err := conn.QueryRow(ctx,
			"SELECT status::text FROM outbox_events WHERE correlation_id = $1",
			correlationID,
		).Scan(&status)
		return err == nil && status == "sent"
	})
	var progressRows int
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM progress WHERE user_id = $1::uuid", deleteUserID,
	).Scan(&progressRows); err != nil {
		t.Fatalf("count progress with worker stopped: %v", err)
	}
	if progressRows != 1 {
		t.Fatalf("progress rows with worker stopped = %d, want 1", progressRows)
	}
	healthResp, err := client.Get("http://" + apiAddr + "/healthz")
	if err != nil {
		t.Fatalf("API availability after delete: %v", err)
	}
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("API health after delete = %d, want 200", healthResp.StatusCode)
	}

	restartedWorker := startGeneratedProcess(t, projectDir, binary, "worker", workerEnv, "worker-restarted")
	waitForIntegration(t, "queued progress consumed after worker restart", 10*time.Second, func() bool {
		var count int
		err := conn.QueryRow(ctx,
			"SELECT count(*) FROM progress WHERE user_id = $1::uuid", deleteUserID,
		).Scan(&count)
		return err == nil && count == 0
	})
	restartedMetricsResp, err := client.Get("http://" + workerAdminAddr + "/metrics")
	if err != nil {
		t.Fatalf("scrape restarted worker metrics: %v", err)
	}
	restartedMetricsBody, _ := io.ReadAll(restartedMetricsResp.Body)
	_ = restartedMetricsResp.Body.Close()
	if !strings.Contains(string(restartedMetricsBody), "framework_rabbit_consume_total") {
		t.Fatalf("restarted worker metrics missing Rabbit consume instruments:\n%s", restartedMetricsBody)
	}
	waitForIntegration(t, "correlated worker consume log", 10*time.Second, func() bool {
		return findGeneratedLog(restartedWorker.logs(), func(record map[string]any) bool {
			return record["msg"] == "rabbit message delivery completed" &&
				record["role"] == "worker" &&
				record["app"] == "progress" &&
				record["service"] == serviceName &&
				record["correlation_id"] == correlationID &&
				record["outcome"] == "ok"
		}) != nil
	})
	waitForIntegration(t, "correlated API outbox log", 10*time.Second, func() bool {
		return findGeneratedLog(api.logs(), func(record map[string]any) bool {
			return record["msg"] == "outbox delivery completed" &&
				record["role"] == "api" &&
				record["service"] == serviceName &&
				record["correlation_id"] == correlationID &&
				record["outcome"] == "ok"
		}) != nil
	})
	if findGeneratedLog(api.logs(), func(record map[string]any) bool {
		return record["msg"] == "http request completed" &&
			record["role"] == "api" &&
			record["correlation_id"] == correlationID &&
			record["route"] == "/v1/users/me"
	}) == nil {
		t.Fatal("API logs missing HTTP delete request correlated with the event")
	}

	if err := restartedWorker.stop(); err != nil {
		t.Fatalf("stop restarted worker: %v", err)
	}
	if err := api.stop(); err != nil {
		t.Fatalf("stop API: %v", err)
	}
}

func runUserExportScenario(t *testing.T, ctx context.Context, projectDir string, baseEnv []string, testURL string) {
	t.Helper()
	provider := authtest.New("g17-web", "g17-web-secret")
	t.Cleanup(provider.Close)
	suffix := randomSuffix(t)
	serviceName := "g17-service"
	apiAudience := "https://api.g17.test/v1"
	correlationID := "g17-export-req-" + suffix
	userA := "99999999-9999-4999-8999-999999999991"
	userB := "99999999-9999-4999-8999-999999999992"

	binary := filepath.Join(t.TempDir(), "server")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/server")
	build.Dir = projectDir
	build.Env = baseEnv
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build generated server for export scenario: %v\n%s", err, output)
	}

	apiAddr := freeLoopbackAddr(t)
	apiAdminAddr := freeLoopbackAddr(t)
	apiEnv := commandEnv(map[string]string{
		"PATH":                     os.Getenv("PATH"),
		"DATABASE_URL":             testURL,
		"HTTP_ADDR":                apiAddr,
		"ADMIN_ADDR":               apiAdminAddr,
		"API_AUDIENCE":             apiAudience,
		"API_ALLOWED_CLIENTS":      "g17-api-client",
		"MCP_ISSUER":               provider.Issuer,
		"MCP_RESOURCE":             "https://mcp.g17.test/mcp",
		"MCP_ALLOWED_CLIENTS":      "g17-mcp-client",
		"AUTH_ISSUER":              provider.Issuer,
		"AUTH_CLIENT_ID":           provider.ClientID,
		"AUTH_CLIENT_SECRET":       provider.ClientSecret,
		"AUTH_REDIRECT_URL":        "http://127.0.0.1/auth/callback",
		"AUTH_LOGOUT_REDIRECT_URL": "http://127.0.0.1/",
		"AUTH_COOKIE_SECURE":       "false",
		"AUTH_HTTP_TIMEOUT":        "2s",
		"OUTBOX_RELAY_INTERVAL":    "50ms",
		"OUTBOX_BASE_BACKOFF":      "50ms",
		"OUTBOX_MAX_BACKOFF":       "200ms",
		"OUTBOX_PUBLISH_TIMEOUT":   "2s",
		"SHUTDOWN_TIMEOUT":         "5s",
		"SERVICE_NAME":             serviceName,
		"APP_VERSION":              "g17",
		"ENVIRONMENT":              "test",
		"LOG_LEVEL":                "info",
		"LOG_FORMAT":               "json",
	})
	api := startGeneratedProcess(t, projectDir, binary, "serve", apiEnv, "g17-api")
	client := &http.Client{Timeout: 3 * time.Second}
	waitForIntegration(t, "export API ready", 10*time.Second, func() bool {
		resp, err := client.Get("http://" + apiAddr + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	conn, err := pgx.Connect(ctx, testURL)
	if err != nil {
		t.Fatalf("connect export database: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx,
		"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Ada Export'), ($2::uuid, 'Grace Export')",
		userA, userB,
	); err != nil {
		t.Fatalf("seed export profiles: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, 'g17-a', $2::uuid), ($1, 'g17-b', $3::uuid)",
		provider.Issuer, userA, userB,
	); err != nil {
		t.Fatalf("seed export bindings: %v", err)
	}
	tokenAWrite := provider.MintAccessToken(
		"g17-a", "g17-api-client", apiAudience,
		[]string{identity.APIScopeProfileWrite}, time.Now().Add(time.Hour),
	)
	tokenARead := provider.MintAccessToken(
		"g17-a", "g17-api-client", apiAudience,
		[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
	)
	tokenBRead := provider.MintAccessToken(
		"g17-b", "g17-api-client", apiAudience,
		[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
	)
	tokenBWrite := provider.MintAccessToken(
		"g17-b", "g17-api-client", apiAudience,
		[]string{identity.APIScopeProfileWrite}, time.Now().Add(time.Hour),
	)

	exportHTTP := func(method, path, token, requestID string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "http://"+apiAddr+path, nil)
		if err != nil {
			t.Fatalf("build %s %s: %v", method, path, err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if requestID != "" {
			req.Header.Set(telemetry.RequestIDHeader, requestID)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read %s %s: %v", method, path, err)
		}
		return resp, body
	}

	resp, body := exportHTTP(http.MethodPost, "/v1/users/me/exports", tokenAWrite, correlationID)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST export status = %d, want 202: %s", resp.StatusCode, body)
	}
	var accepted struct {
		ID      string `json:"id"`
		Status  string `json:"status"`
		Profile *struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"profile"`
	}
	if err := json.Unmarshal(body, &accepted); err != nil {
		t.Fatalf("decode accepted export: %v", err)
	}
	if accepted.ID == "" || accepted.Status != "pending" || accepted.Profile != nil {
		t.Fatalf("accepted export = %+v", accepted)
	}
	var storedStatus string
	if err := conn.QueryRow(ctx,
		"SELECT status FROM user_exports WHERE id = $1::uuid", accepted.ID,
	).Scan(&storedStatus); err != nil {
		t.Fatalf("read pending export: %v", err)
	}
	if storedStatus != "pending" {
		t.Fatalf("stored export status = %q, want pending", storedStatus)
	}
	var jobArgs string
	if err := conn.QueryRow(ctx,
		"SELECT args::text FROM river_job WHERE kind = 'users.export' AND args->>'export_id' = $1",
		accepted.ID,
	).Scan(&jobArgs); err != nil {
		t.Fatalf("read export job args: %v", err)
	}
	var argsMap map[string]any
	if err := json.Unmarshal([]byte(jobArgs), &argsMap); err != nil {
		t.Fatalf("decode export job args: %v", err)
	}
	if len(argsMap) != 2 || argsMap["export_id"] != accepted.ID || argsMap["correlation_id"] != correlationID {
		t.Fatalf("export job args = %v, want only export_id and correlation_id", argsMap)
	}

	pendingResp, pendingBody := exportHTTP(http.MethodGet, "/v1/users/me/exports/"+accepted.ID, tokenARead, "")
	if pendingResp.StatusCode != http.StatusOK {
		t.Fatalf("GET pending export status = %d: %s", pendingResp.StatusCode, pendingBody)
	}
	var pendingExport struct {
		ID      string `json:"id"`
		Status  string `json:"status"`
		Profile *struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"profile"`
	}
	if err := json.Unmarshal(pendingBody, &pendingExport); err != nil {
		t.Fatalf("decode pending export: %v", err)
	}
	if pendingExport.Status != "pending" || pendingExport.Profile != nil {
		t.Fatalf("pending export = %+v", pendingExport)
	}
	otherResp, _ := exportHTTP(http.MethodGet, "/v1/users/me/exports/"+accepted.ID, tokenBRead, "")
	if otherResp.StatusCode != http.StatusNotFound {
		t.Fatalf("other user GET export status = %d, want 404", otherResp.StatusCode)
	}

	workerAdminAddr := freeLoopbackAddr(t)
	workerEnv := commandEnv(map[string]string{
		"PATH":                      os.Getenv("PATH"),
		"DATABASE_URL":              testURL,
		"WORKER_DATABASE_MAX_CONNS": "2",
		"WORKER_ADMIN_ADDR":         workerAdminAddr,
		"SHUTDOWN_TIMEOUT":          "5s",
		"SERVICE_NAME":              serviceName,
		"APP_VERSION":               "g17",
		"ENVIRONMENT":               "test",
		"LOG_LEVEL":                 "info",
		"LOG_FORMAT":                "json",
	})
	worker := startGeneratedProcess(t, projectDir, binary, "worker", workerEnv, "g17-worker")
	waitForIntegration(t, "export worker ready", 10*time.Second, func() bool {
		resp, err := client.Get("http://" + workerAdminAddr + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	waitForIntegration(t, "export ready after worker start", 10*time.Second, func() bool {
		resp, body := exportHTTP(http.MethodGet, "/v1/users/me/exports/"+accepted.ID, tokenARead, "")
		return resp.StatusCode == http.StatusOK &&
			json.Unmarshal(body, &pendingExport) == nil && pendingExport.Status == "ready"
	})
	readyResp, readyBody := exportHTTP(http.MethodGet, "/v1/users/me/exports/"+accepted.ID, tokenARead, "")
	if readyResp.StatusCode != http.StatusOK {
		t.Fatalf("GET ready export status = %d: %s", readyResp.StatusCode, readyBody)
	}
	var readyExport struct {
		ID      string `json:"id"`
		Status  string `json:"status"`
		Profile *struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"profile"`
	}
	if err := json.Unmarshal(readyBody, &readyExport); err != nil {
		t.Fatalf("decode ready export: %v", err)
	}
	if readyExport.Profile == nil || readyExport.Profile.ID != userA || readyExport.Profile.Name != "Ada Export" {
		t.Fatalf("ready export profile = %+v, want seeded profile", readyExport.Profile)
	}
	waitForIntegration(t, "worker export log correlated with request", 10*time.Second, func() bool {
		return findGeneratedLog(worker.logs(), func(record map[string]any) bool {
			return record["msg"] == "river job completed" &&
				record["role"] == "worker" &&
				record["job_kind"] == "users.export" &&
				record["correlation_id"] == correlationID &&
				record["outcome"] == "ok"
		}) != nil
	})
	waitForIntegration(t, "API export request log correlated with worker", 10*time.Second, func() bool {
		return findGeneratedLog(api.logs(), func(record map[string]any) bool {
			return record["msg"] == "http request completed" &&
				record["role"] == "api" &&
				record["correlation_id"] == correlationID &&
				record["route"] == "/v1/users/me/exports"
		}) != nil
	})

	if _, err := conn.Exec(ctx,
		`INSERT INTO river_job (kind, args, queue, max_attempts)
		 VALUES ('users.export', $1::jsonb, 'users', 3)`,
		fmt.Sprintf(`{"export_id":%q,"correlation_id":"g17-export-repeat"}`, accepted.ID),
	); err != nil {
		t.Fatalf("insert duplicate export job: %v", err)
	}
	waitForIntegration(t, "repeated export execution completed", 10*time.Second, func() bool {
		var completed int
		err := conn.QueryRow(ctx,
			`SELECT count(*) FROM river_job
			 WHERE kind = 'users.export'
			   AND args->>'export_id' = $1
			   AND state = 'completed'`,
			accepted.ID,
		).Scan(&completed)
		return err == nil && completed == 2
	})
	var exportRows int
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM user_exports WHERE id = $1::uuid", accepted.ID,
	).Scan(&exportRows); err != nil {
		t.Fatalf("count repeated export rows: %v", err)
	}
	if exportRows != 1 {
		t.Fatalf("rows after repeated execution = %d, want 1", exportRows)
	}

	if err := worker.stop(); err != nil {
		t.Fatalf("stop export worker: %v", err)
	}
	deleteQueuedResp, deleteQueuedBody := exportHTTP(http.MethodPost, "/v1/users/me/exports", tokenAWrite, "g17-delete-queued")
	if deleteQueuedResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST export before deletion status = %d: %s", deleteQueuedResp.StatusCode, deleteQueuedBody)
	}
	var deleteQueued struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(deleteQueuedBody, &deleteQueued); err != nil {
		t.Fatalf("decode queued deletion export: %v", err)
	}
	deleteResp, deleteBody := exportHTTP(http.MethodDelete, "/v1/users/me", tokenAWrite, "g17-delete-account")
	if deleteResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE account status = %d: %s", deleteResp.StatusCode, deleteBody)
	}
	var rowsForA int
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM user_exports WHERE user_id = $1::uuid", userA,
	).Scan(&rowsForA); err != nil {
		t.Fatalf("count exports after deletion: %v", err)
	}
	if rowsForA != 0 {
		t.Fatalf("exports after account deletion = %d, want 0", rowsForA)
	}
	worker = startGeneratedProcess(t, projectDir, binary, "worker", workerEnv, "g17-worker-after-delete")
	waitForIntegration(t, "queued export for deleted account completed", 10*time.Second, func() bool {
		var state string
		err := conn.QueryRow(ctx,
			`SELECT state::text FROM river_job
			 WHERE kind = 'users.export' AND args->>'export_id' = $1`,
			deleteQueued.ID,
		).Scan(&state)
		return err == nil && state == "completed"
	})
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM user_exports WHERE user_id = $1::uuid", userA,
	).Scan(&rowsForA); err != nil {
		t.Fatalf("count exports after queued deletion job: %v", err)
	}
	if rowsForA != 0 {
		t.Fatalf("exports after queued deletion job = %d, want 0", rowsForA)
	}

	expireResp, expireBody := exportHTTP(http.MethodPost, "/v1/users/me/exports", tokenBWrite, "g17-expiring")
	if expireResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST expiring export status = %d: %s", expireResp.StatusCode, expireBody)
	}
	var expiring struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(expireBody, &expiring); err != nil {
		t.Fatalf("decode expiring export: %v", err)
	}
	waitForIntegration(t, "expiring export ready", 10*time.Second, func() bool {
		var status string
		err := conn.QueryRow(ctx,
			"SELECT status FROM user_exports WHERE id = $1::uuid", expiring.ID,
		).Scan(&status)
		return err == nil && status == "ready"
	})
	if err := worker.stop(); err != nil {
		t.Fatalf("stop export worker before expiry: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"UPDATE user_exports SET expires_at = now() - interval '1 hour' WHERE id = $1::uuid",
		expiring.ID,
	); err != nil {
		t.Fatalf("expire export row: %v", err)
	}
	expiredResp, _ := exportHTTP(http.MethodGet, "/v1/users/me/exports/"+expiring.ID, tokenBRead, "")
	if expiredResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET expired export status = %d, want 404", expiredResp.StatusCode)
	}
	worker = startGeneratedProcess(t, projectDir, binary, "worker", workerEnv, "g17-worker-sweep")
	waitForIntegration(t, "missed schedule sweep removed expired export", 10*time.Second, func() bool {
		var count int
		err := conn.QueryRow(ctx,
			"SELECT count(*) FROM user_exports WHERE id = $1::uuid", expiring.ID,
		).Scan(&count)
		return err == nil && count == 0
	})
	if err := worker.stop(); err != nil {
		t.Fatalf("stop sweep worker: %v", err)
	}
	worker = startGeneratedProcess(t, projectDir, binary, "worker", workerEnv, "g17-worker-sweep-repeat")
	waitForIntegration(t, "repeated sweep completed cleanly", 10*time.Second, func() bool {
		return findGeneratedLog(worker.logs(), func(record map[string]any) bool {
			return record["msg"] == "river job completed" &&
				record["role"] == "worker" &&
				record["job_kind"] == "users.export_sweep" &&
				record["outcome"] == "ok"
		}) != nil
	})
	if err := worker.stop(); err != nil {
		t.Fatalf("stop repeated sweep worker: %v", err)
	}
	if err := api.stop(); err != nil {
		t.Fatalf("stop export API: %v", err)
	}
}
