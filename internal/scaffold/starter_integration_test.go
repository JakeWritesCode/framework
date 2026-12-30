package scaffold

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
	const candidateVersion = "v0.1.0"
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
		"FRAMEWORK_REQUIRE_RABBIT":    "",
		"FRAMEWORK_TEST_RABBIT_URL":   "",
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
}

func assertGeneratedProject(t *testing.T, projectDir, repoRoot string) {
	t.Helper()
	forbidden := []string{
		".env",
		"compose.test.yaml",
		"fixes.md",
		"plan.md",
		".golangci.yml",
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
	if !strings.Contains(mod, "\n\t"+OapiCodegenPackage+"\n") {
		t.Errorf("generated go.mod does not pin oapi-codegen:\n%s", mod)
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
		"cmd/progress/main.go",
		"internal/users/app.go",
		"internal/users/openapi.yaml",
		"internal/users/users_test.go",
		"internal/db/migrations/00001_users.sql",
		"internal/db/migrations/00004_progress.sql",
		"compose.yaml",
		".env.example",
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
	if version < 4 {
		t.Fatalf("goose version = %d, want at least 4", version)
	}
	for _, table := range []string{"profiles", "identity_bindings", "sessions", "outbox_events", "progress"} {
		var exists bool
		if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Errorf("migrated database missing table %s", table)
		}
	}
}

func writeCandidateProxy(t *testing.T, repoRoot, proxyDir, version string) {
	t.Helper()
	moduleDir := filepath.Join(proxyDir, filepath.FromSlash(FrameworkModule), "@v")
	if err := os.MkdirAll(moduleDir, 0o755); err != nil {
		t.Fatalf("create proxy module directory: %v", err)
	}
	files := []string{"go.mod", "go.sum"}
	for _, dir := range []string{"apptest", "cmd", "identity", "internal", "outbox", "postgres", "problem", "rabbit", "telemetry"} {
		base := filepath.Join(repoRoot, dir)
		if err := filepath.WalkDir(base, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				switch entry.Name() {
				case ".git", ".idea":
					return filepath.SkipDir
				}
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			relative, err := filepath.Rel(repoRoot, path)
			if err != nil {
				return err
			}
			files = append(files, filepath.ToSlash(relative))
			return nil
		}); err != nil {
			t.Fatalf("collect candidate module files from %s: %v", dir, err)
		}
	}
	sort.Strings(files)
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

func runTestCommand(t *testing.T, ctx context.Context, dir string, env []string, name string, args ...string) {
	t.Helper()
	command := exec.CommandContext(ctx, name, args...)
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
