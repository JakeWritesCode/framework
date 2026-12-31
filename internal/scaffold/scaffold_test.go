package scaffold

import (
	"archive/zip"
	"bytes"
	"context"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestStarterManifestPackagesOnlyExplicitFiles(t *testing.T) {
	manifest := make(map[string]struct{}, len(starterManifest))
	for _, path := range starterManifest {
		if _, duplicate := manifest[path]; duplicate {
			t.Fatalf("duplicate starter manifest entry %q", path)
		}
		manifest[path] = struct{}{}
		if _, err := fs.Stat(starterFS, path); err != nil {
			t.Fatalf("manifest file %q is not embedded: %v", path, err)
		}
	}
	embedded := make(map[string]struct{})
	if err := fs.WalkDir(starterFS, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		embedded[path] = struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("walk embedded starter: %v", err)
	}
	if len(embedded) != len(manifest) {
		t.Fatalf("embedded file count = %d, manifest count = %d", len(embedded), len(manifest))
	}
	for path := range embedded {
		if _, ok := manifest[path]; !ok {
			t.Errorf("embedded starter file %q is not in explicit manifest", path)
		}
	}
	for _, forbidden := range []string{
		"starter/.env",
		"starter/.idea",
		"starter/fixes.md",
		"starter/plan.md",
	} {
		if _, ok := manifest[forbidden]; ok {
			t.Errorf("developer file %q must not be packaged", forbidden)
		}
	}
	for _, required := range []string{
		"starter/.env.example",
		"starter/.golangci.yml",
		"starter/.github/workflows/ci.yml",
		"starter/Makefile",
		"starter/compose.yaml",
		"starter/compose.test.yaml",
		"starter/internal/users/internal/ingress/api/api.gen.go",
		"starter/internal/users/events/testdata/users_deleted_v1.json",
	} {
		if _, ok := manifest[required]; !ok {
			t.Errorf("required starter file %q is missing from manifest", required)
		}
	}
}

func TestRenderStarterRewritesProjectImportsOnly(t *testing.T) {
	files, err := renderStarter("example.com/orchard", "1.27.5")
	if err != nil {
		t.Fatalf("render starter: %v", err)
	}
	for name, data := range files {
		if bytes.Contains(data, []byte(StarterImportPrefix)) {
			t.Errorf("%s still contains starter import prefix", name)
		}
		if bytes.Contains(data, []byte("/Users/")) {
			t.Errorf("%s contains a checkout path", name)
		}
	}
	app := string(files["internal/users/app.go"])
	if !strings.Contains(app, `"example.com/orchard/internal/users/internal/domain"`) {
		t.Errorf("app.go missing rewritten project import:\n%s", app)
	}
	if !strings.Contains(app, `"github.com/JakeWritesCode/framework/identity"`) {
		t.Errorf("app.go missing retained framework import:\n%s", app)
	}
	host := string(files["cmd/server/host.go"])
	if !strings.Contains(host, `"example.com/orchard/internal/config"`) {
		t.Errorf("host.go missing rewritten config import:\n%s", host)
	}
	for _, frameworkImport := range []string{
		`"github.com/JakeWritesCode/framework/identity"`,
		`"github.com/JakeWritesCode/framework/outbox"`,
		`"github.com/JakeWritesCode/framework/postgres"`,
		`"github.com/JakeWritesCode/framework/telemetry"`,
	} {
		if !strings.Contains(host, frameworkImport) {
			t.Errorf("host.go missing retained framework import %s", frameworkImport)
		}
	}
	compose := string(files["compose.yaml"])
	if strings.Index(compose, "\n  rabbitmq:") > strings.Index(compose, "\nvolumes:") {
		t.Errorf("compose.yaml rabbitmq service is not under services:\n%s", compose)
	}
	if dockerfile := string(files["Dockerfile"]); !strings.Contains(dockerfile, "golang:1.27.5-alpine") || strings.Contains(dockerfile, "{{GO_VERSION}}") {
		t.Errorf("Dockerfile Go version was not rendered from go.mod:\n%s", dockerfile)
	}
	if makefile := string(files["Makefile"]); !strings.Contains(makefile, "GOTOOLCHAIN := go1.27.5") || strings.Contains(makefile, "{{GO_VERSION}}") {
		t.Errorf("Makefile GOTOOLCHAIN was not rendered from go.mod:\n%s", makefile)
	}
}

func TestInitConflictLeavesEveryFileUnchanged(t *testing.T) {
	root := t.TempDir()
	originalMod := "module example.com/garden\n\ngo 1.26.12\n"
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(originalMod), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	editedPath := filepath.Join(root, "internal", "users", "app.go")
	if err := os.MkdirAll(filepath.Dir(editedPath), 0o755); err != nil {
		t.Fatalf("create existing directory: %v", err)
	}
	edited := []byte("// project-specific edit\npackage users\n")
	if err := os.WriteFile(editedPath, edited, 0o644); err != nil {
		t.Fatalf("write edited file: %v", err)
	}
	err := Init(context.Background(), root)
	if err == nil {
		t.Fatal("Init succeeded despite conflict")
	}
	if !strings.Contains(err.Error(), "refusing to overwrite") {
		t.Fatalf("Init conflict error = %v", err)
	}
	gotEdited, err := os.ReadFile(editedPath)
	if err != nil {
		t.Fatalf("read edited file: %v", err)
	}
	if !bytes.Equal(gotEdited, edited) {
		t.Fatalf("edited file changed:\n%s", gotEdited)
	}
	gotMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	if string(gotMod) != originalMod {
		t.Fatalf("go.mod changed on conflict:\n%s", gotMod)
	}
	if _, err := os.Stat(filepath.Join(root, "compose.yaml")); !os.IsNotExist(err) {
		t.Fatalf("compose.yaml was written despite conflict: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.sum")); !os.IsNotExist(err) {
		t.Fatalf("go.sum was written despite conflict: %v", err)
	}
}

func TestInitConflictingWorkflowLeavesProjectUnchanged(t *testing.T) {
	root := t.TempDir()
	originalMod := "module example.com/garden\n\ngo 1.26.12\n"
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(originalMod), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	workflowPath := filepath.Join(root, ".github", "workflows", "ci.yml")
	if err := os.MkdirAll(filepath.Dir(workflowPath), 0o755); err != nil {
		t.Fatalf("create workflow directory: %v", err)
	}
	customWorkflow := []byte("name: Existing CI\non: workflow_dispatch\n")
	if err := os.WriteFile(workflowPath, customWorkflow, 0o644); err != nil {
		t.Fatalf("write workflow: %v", err)
	}
	err := Init(context.Background(), root)
	if err == nil || !strings.Contains(err.Error(), "refusing to overwrite") {
		t.Fatalf("Init conflict error = %v", err)
	}
	gotWorkflow, err := os.ReadFile(workflowPath)
	if err != nil {
		t.Fatalf("read workflow: %v", err)
	}
	if !bytes.Equal(gotWorkflow, customWorkflow) {
		t.Fatalf("workflow changed on conflict:\n%s", gotWorkflow)
	}
	if _, err := os.Stat(filepath.Join(root, "Makefile")); !os.IsNotExist(err) {
		t.Fatalf("Makefile was written despite workflow conflict: %v", err)
	}
	gotMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	if string(gotMod) != originalMod {
		t.Fatalf("go.mod changed on conflict:\n%s", gotMod)
	}
}

func TestInitRequiresModule(t *testing.T) {
	root := t.TempDir()
	err := Init(context.Background(), root)
	if err == nil || !strings.Contains(err.Error(), "go.mod not found") {
		t.Fatalf("Init without go.mod error = %v", err)
	}
}

func TestPlanAddUsersAllocatesNextMigrationNumbersAndSkipsHostFiles(t *testing.T) {
	root := t.TempDir()
	migrationsDir := filepath.Join(root, "internal", "db", "migrations")
	if err := os.MkdirAll(migrationsDir, 0o755); err != nil {
		t.Fatalf("create migrations dir: %v", err)
	}
	existingMigration := "-- existing schema\nCREATE TABLE garden_notes (id serial PRIMARY KEY);\n"
	if err := os.WriteFile(filepath.Join(migrationsDir, "00001_existing.sql"), []byte(existingMigration), 0o644); err != nil {
		t.Fatalf("write existing migration: %v", err)
	}
	existingMigrationsGo := "package migrations\n\n// existing project runner\nvar Existing = true\n"
	if err := os.WriteFile(filepath.Join(migrationsDir, "migrations.go"), []byte(existingMigrationsGo), 0o644); err != nil {
		t.Fatalf("write existing migrations.go: %v", err)
	}
	rendered, err := renderStarter("example.com/existing", "1.27.5")
	if err != nil {
		t.Fatalf("render starter: %v", err)
	}
	files, migrations, err := planAddUsers(root, rendered)
	if err != nil {
		t.Fatalf("plan add users: %v", err)
	}
	wantMigrations := []string{
		"internal/db/migrations/00002_users.sql",
		"internal/db/migrations/00003_sessions.sql",
		"internal/db/migrations/00004_outbox.sql",
		"internal/db/migrations/00005_progress.sql",
		"internal/db/migrations/00006_outbox_transport_retries.sql",
		"internal/db/migrations/00007_river.sql",
		"internal/db/migrations/00008_user_exports.sql",
		"internal/db/migrations/00009_user_export_failed.sql",
	}
	if len(migrations) != len(wantMigrations) {
		t.Fatalf("migrations = %+v, want %d entries", migrations, len(wantMigrations))
	}
	for index, migration := range migrations {
		if migration.Target != wantMigrations[index] {
			t.Errorf("migration %d target = %q, want %q", index, migration.Target, wantMigrations[index])
		}
		data, ok := files[migration.Target]
		if !ok {
			t.Errorf("planned files missing %s", migration.Target)
			continue
		}
		if !bytes.Equal(data, rendered[migration.Source]) {
			t.Errorf("migration %s content changed", migration.Target)
		}
	}
	if _, ok := files["internal/db/migrations/migrations.go"]; ok {
		t.Error("existing migrations.go must be left untouched")
	}
	if _, ok := files["internal/db/migrations/00001_existing.sql"]; ok {
		t.Error("existing migration must not be targeted")
	}
	if _, ok := files["internal/users/app.go"]; !ok {
		t.Error("planned files missing users app")
	}
	if _, ok := files["internal/progress/app.go"]; !ok {
		t.Error("planned files missing progress example")
	}
	app := string(files["internal/users/app.go"])
	if !strings.Contains(app, `"example.com/existing/internal/users/internal/domain"`) {
		t.Errorf("add users app imports were not rewritten:\n%s", app)
	}
	if !strings.Contains(app, `"github.com/JakeWritesCode/framework/identity"`) {
		t.Errorf("add users app lost framework import:\n%s", app)
	}
	for _, excluded := range []string{
		"cmd/server/main.go",
		"cmd/server/worker.go",
		"internal/config/config.go",
		"compose.yaml",
		"Makefile",
		".golangci.yml",
		".github/workflows/ci.yml",
		".env.example",
	} {
		if _, ok := files[excluded]; ok {
			t.Errorf("add users must leave host/deployment file %s untouched", excluded)
		}
	}
}

func TestPlanAddUsersUsesFirstNumbersWhenProjectHasNoMigrations(t *testing.T) {
	root := t.TempDir()
	rendered, err := renderStarter("example.com/fresh", "1.27.5")
	if err != nil {
		t.Fatalf("render starter: %v", err)
	}
	files, migrations, err := planAddUsers(root, rendered)
	if err != nil {
		t.Fatalf("plan add users: %v", err)
	}
	if len(migrations) != 8 || migrations[0].Target != "internal/db/migrations/00001_users.sql" {
		t.Fatalf("migrations = %+v, want starting at 00001_users.sql", migrations)
	}
	if err := applyMigrationPackage(root, "example.com/fresh", files, int64(len(migrations)), starterUsersRequiredTables); err != nil {
		t.Fatalf("apply migration package: %v", err)
	}
	if _, ok := files["internal/db/migrations/migrations.go"]; !ok {
		t.Error("fresh project should receive migrations.go")
	}
}

func TestAppTemplateManifestPackagesOnlyExplicitFiles(t *testing.T) {
	manifest := make(map[string]struct{}, len(appTemplateManifest))
	for _, entry := range appTemplateManifest {
		if _, duplicate := manifest[entry.Source]; duplicate {
			t.Fatalf("duplicate app template manifest entry %q", entry.Source)
		}
		manifest[entry.Source] = struct{}{}
		if _, err := fs.Stat(appTemplateFS, entry.Source); err != nil {
			t.Fatalf("app template %q is not embedded: %v", entry.Source, err)
		}
	}
	embedded := make(map[string]struct{})
	if err := fs.WalkDir(appTemplateFS, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		embedded[path] = struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("walk embedded app templates: %v", err)
	}
	if len(embedded) != len(manifest) {
		t.Fatalf("embedded app template count = %d, manifest count = %d", len(embedded), len(manifest))
	}
	for path := range embedded {
		if _, ok := manifest[path]; !ok {
			t.Errorf("embedded app template %q is not in explicit manifest", path)
		}
	}
}

func TestRenderAppTemplateProducesBlankEditableApp(t *testing.T) {
	files, migration, err := renderAppTemplate("example.com/garden", "invoices")
	if err != nil {
		t.Fatalf("render app template: %v", err)
	}
	for name, data := range files {
		for _, token := range []string{"__NAME__", "__MODULE__", "__EXPORTED__"} {
			if bytes.Contains(data, []byte(token)) {
				t.Errorf("template file %s still contains placeholder %s", name, token)
			}
		}
		if bytes.Contains(data, []byte(StarterImportPrefix)) {
			t.Errorf("template file %s contains starter import prefix", name)
		}
	}
	required := []string{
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
	}
	for _, name := range required {
		if _, ok := files[name]; !ok {
			t.Errorf("rendered app missing %s", name)
		}
	}
	app := string(files["internal/invoices/app.go"])
	for _, want := range []string{
		"package invoices",
		`"example.com/garden/internal/invoices/internal/domain"`,
		`"example.com/garden/internal/invoices/internal/ingress"`,
		`"example.com/garden/internal/invoices/internal/store"`,
		"func New(pool *pgxpool.Pool, cfg Config) (*App, error)",
		"func (a *App) Routes(router chi.Router)",
		"func (a *App) RegisterTools(server *mcp.Server)",
	} {
		if !strings.Contains(app, want) {
			t.Errorf("rendered app.go missing %q:\n%s", want, app)
		}
	}
	testFile := string(files["internal/invoices/invoices_test.go"])
	for _, want := range []string{
		"func withInvoices(t *testing.T, fn func(*fixture))",
		"apptest.WithPostgres(t, migrations.Files",
		"TestBlankInvoicesAppConstructsAndRegisters",
		"mcp.NewInMemoryTransports()",
	} {
		if !strings.Contains(testFile, want) {
			t.Errorf("rendered invoices_test.go missing %q:\n%s", want, testFile)
		}
	}
	events := string(files["internal/invoices/events/events.go"])
	if !strings.Contains(events, "invoices example.v1") && !strings.Contains(events, "invoices.example.v1") {
		t.Errorf("rendered events example missing versioned type:\n%s", events)
	}
	openapi := string(files["internal/invoices/openapi.yaml"])
	if !strings.Contains(openapi, "paths: {}") {
		t.Errorf("blank app OpenAPI contract has paths:\n%s", openapi)
	}
	if !strings.Contains(string(migration), "-- +goose Up") || !strings.Contains(string(migration), "-- +goose Down") {
		t.Errorf("rendered migration missing Goose Up/Down:\n%s", migration)
	}
	wiring := startAppWiring("example.com/garden", "invoices", "internal/db/migrations/00005_invoices.sql")
	for _, want := range []string{
		`"example.com/garden/internal/invoices"`,
		`invoicesApp, err := invoices.New(h.pool, invoices.Config{`,
		`return nil, fmt.Errorf("create invoices app: %w", err)`,
		"invoicesApp.Routes(router)",
		"invoicesApp.RegisterTools(mcpServer)",
		"internal/db/migrations/00005_invoices.sql",
	} {
		if !strings.Contains(wiring, want) {
			t.Errorf("startapp wiring missing %q:\n%s", want, wiring)
		}
	}
}

func TestValidateAppName(t *testing.T) {
	for _, valid := range []string{"invoices", "billing", "billing_v2", "app2"} {
		if err := validateAppName(valid); err != nil {
			t.Errorf("validateAppName(%q) = %v, want nil", valid, err)
		}
	}
	for _, invalid := range []string{
		"",
		"Invoices",
		"invoices-api",
		"../invoices",
		"foo/bar",
		`foo\bar`,
		"123",
		"_invoices",
		"func",
		"select",
		"type",
		"package",
		"main",
		"vendor",
		"internal",
		"testdata",
		"invoices.v2",
	} {
		if err := validateAppName(invalid); err == nil {
			t.Errorf("validateAppName(%q) = nil, want error", invalid)
		}
	}
}

func TestEnsureEnvIgnoredPreservesRulesAndIsIdempotent(t *testing.T) {
	root := t.TempDir()
	if err := ensureEnvIgnored(root); err != nil {
		t.Fatalf("create .gitignore: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(root, ".gitignore"))
	if err != nil {
		t.Fatalf("read created .gitignore: %v", err)
	}
	if string(data) != ".env\n" {
		t.Fatalf("created .gitignore = %q", data)
	}
	existing := "node_modules/\n# keep this rule\n.env.example\n"
	if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte(existing), 0o644); err != nil {
		t.Fatalf("write existing .gitignore: %v", err)
	}
	if err := ensureEnvIgnored(root); err != nil {
		t.Fatalf("update .gitignore: %v", err)
	}
	updated, err := os.ReadFile(filepath.Join(root, ".gitignore"))
	if err != nil {
		t.Fatalf("read updated .gitignore: %v", err)
	}
	if string(updated) != existing+".env\n" {
		t.Fatalf("updated .gitignore = %q, want preserved rules plus .env", updated)
	}
	if err := ensureEnvIgnored(root); err != nil {
		t.Fatalf("second update .gitignore: %v", err)
	}
	again, err := os.ReadFile(filepath.Join(root, ".gitignore"))
	if err != nil {
		t.Fatalf("read .gitignore again: %v", err)
	}
	if string(again) != string(updated) {
		t.Fatalf(".gitignore changed on second call: %q", again)
	}
}

func TestInspectExistingMigrationsRejectsDuplicateVersionsAcrossPaddingAndSuffix(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"00001_notes.sql", "1_other.sql"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("-- +goose Up\nSELECT 1;\n"), 0o644); err != nil {
			t.Fatalf("write migration %s: %v", name, err)
		}
	}
	if _, err := inspectExistingMigrations(root); err == nil || !strings.Contains(err.Error(), "duplicate migration versions") {
		t.Fatalf("duplicate migration error = %v", err)
	}
	if _, _, err := nextMigrationNumber(root); err == nil || !strings.Contains(err.Error(), "duplicate migration versions") {
		t.Fatalf("nextMigrationNumber duplicate error = %v", err)
	}
}

func TestInitRejectsExistingNumberedMigrationSequenceWithoutChanges(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/existing\n\ngo 1.26.12\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	migrationDir := filepath.Join(root, "internal", "db", "migrations")
	if err := os.MkdirAll(migrationDir, 0o755); err != nil {
		t.Fatalf("create migration dir: %v", err)
	}
	migrationPath := filepath.Join(migrationDir, "00001_notes.sql")
	if err := os.WriteFile(migrationPath, []byte("-- +goose Up\nSELECT 1;\n"), 0o644); err != nil {
		t.Fatalf("write existing migration: %v", err)
	}
	before := snapshotProjectFiles(t, root)
	err := Init(context.Background(), root)
	if err == nil {
		t.Fatal("Init accepted an existing numbered migration sequence")
	}
	if !strings.Contains(err.Error(), "use go tool framework add users") {
		t.Fatalf("Init migration conflict error = %v", err)
	}
	assertProjectSnapshotEqual(t, before, snapshotProjectFiles(t, root), "init migration conflict")
}

func TestMigrationPackageInspectionAndAdapter(t *testing.T) {
	incompatible := t.TempDir()
	dir := filepath.Join(incompatible, "internal", "db", "migrations")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create migrations dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "migrations.go"), []byte("package migrations\n"), 0o644); err != nil {
		t.Fatalf("write incompatible helper: %v", err)
	}
	state, err := inspectMigrationPackage(incompatible)
	if err != nil {
		t.Fatalf("inspect incompatible package: %v", err)
	}
	if state.compatible || len(state.missing) != 3 {
		t.Fatalf("incompatible package state = %+v, want missing Files, Up, Ready", state)
	}
	files := map[string][]byte{}
	if err := applyMigrationPackage(incompatible, "example.com/incompatible", files, 3, nil); err == nil {
		t.Fatal("applyMigrationPackage accepted incompatible package")
	}
	if len(files) != 0 {
		t.Fatalf("incompatible package caused files: %v", files)
	}

	compatible := t.TempDir()
	if err := os.MkdirAll(filepath.Join(compatible, "internal", "db", "migrations"), 0o755); err != nil {
		t.Fatalf("create compatible migrations dir: %v", err)
	}
	helper := `package migrations

import "embed"

//go:embed *.sql
var Files embed.FS

func Up(ctx context.Context, pool *pgxpool.Pool) error { return nil }
func Ready(ctx context.Context, pool *pgxpool.Pool) error { return nil }
`
	if err := os.WriteFile(filepath.Join(compatible, "internal", "db", "migrations", "helper.go"), []byte(helper), 0o644); err != nil {
		t.Fatalf("write compatible helper: %v", err)
	}
	state, err = inspectMigrationPackage(compatible)
	if err != nil {
		t.Fatalf("inspect compatible package: %v", err)
	}
	if !state.compatible || len(state.missing) != 0 {
		t.Fatalf("compatible package state = %+v", state)
	}
	compatibleFiles := map[string][]byte{}
	if err := applyMigrationPackage(compatible, "example.com/compatible", compatibleFiles, 4, starterUsersRequiredTables); err != nil {
		t.Fatalf("applyMigrationPackage compatible: %v", err)
	}
	if _, generated := compatibleFiles["internal/db/migrations/migrations.go"]; generated {
		t.Fatal("compatible helper in another file must not be replaced")
	}

	fresh := t.TempDir()
	freshFiles := map[string][]byte{}
	if err := applyMigrationPackage(fresh, "example.com/fresh", freshFiles, 6, []string{"profiles", "sessions"}); err != nil {
		t.Fatalf("applyMigrationPackage fresh: %v", err)
	}
	generated := string(freshFiles["internal/db/migrations/migrations.go"])
	for _, want := range []string{
		"const RequiredVersion int64 = 6",
		"to_regclass('goose_db_version') IS NOT NULL",
		"to_regclass('profiles') IS NOT NULL",
		"to_regclass('sessions') IS NOT NULL",
		"var Files embed.FS",
		"func Up(ctx context.Context, pool *pgxpool.Pool) error",
		"func Ready(ctx context.Context, pool *pgxpool.Pool) error",
	} {
		if !strings.Contains(generated, want) {
			t.Errorf("generated migration helper missing %q:\n%s", want, generated)
		}
	}
}

func TestInitRollbackRestoresExistingDirectoriesAndFiles(t *testing.T) {
	root := t.TempDir()
	mod := "module example.com/rollback\n\ngo 1.26.12\n\nrequire github.com/JakeWritesCode/framework v9.9.9\n"
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(mod), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	existingDir := filepath.Join(root, "internal", "db")
	if err := os.MkdirAll(existingDir, 0o755); err != nil {
		t.Fatalf("create existing empty directory: %v", err)
	}
	ignore := "node_modules/\n"
	if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte(ignore), 0o644); err != nil {
		t.Fatalf("write .gitignore: %v", err)
	}
	beforeFiles := snapshotProjectFiles(t, root)
	beforeDirs := snapshotProjectDirs(t, root)
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOSUMDB", "off")
	err := Init(context.Background(), root)
	if err == nil {
		t.Fatal("Init succeeded despite tidy failure")
	}
	assertProjectSnapshotEqual(t, beforeFiles, snapshotProjectFiles(t, root), "rollback files")
	afterDirs := snapshotProjectDirs(t, root)
	if len(afterDirs) != len(beforeDirs) {
		t.Fatalf("rollback directories = %v, want %v", afterDirs, beforeDirs)
	}
	for dir := range beforeDirs {
		if !afterDirs[dir] {
			t.Errorf("rollback removed existing directory %s", dir)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "internal", "db", "migrations")); !os.IsNotExist(err) {
		t.Errorf("rollback left new migrations directory: %v", err)
	}
}

func snapshotProjectDirs(t *testing.T, root string) map[string]bool {
	t.Helper()
	dirs := make(map[string]bool)
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			dirs[filepath.ToSlash(relative)] = true
		}
		return nil
	}); err != nil {
		t.Fatalf("snapshot project directories: %v", err)
	}
	return dirs
}

func TestCandidateProxyPackagesTrackedManifestOnly(t *testing.T) {
	repo := t.TempDir()
	write := func(relative string, data []byte) {
		t.Helper()
		target := filepath.Join(repo, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatalf("create dir for %s: %v", relative, err)
		}
		if err := os.WriteFile(target, data, 0o644); err != nil {
			t.Fatalf("write %s: %v", relative, err)
		}
	}
	write("go.mod", []byte("module github.com/JakeWritesCode/framework\n\ngo 1.26.12\n"))
	write("go.sum", []byte(""))
	write("internal/scaffold/starter/.env.example", []byte("SAFE=1\n"))
	write("internal/scaffold/starter/.env", []byte("LOCAL_SECRET=not-packaged\n"))
	write("internal/scaffold/starter/NOT_IN_MANIFEST.txt", []byte("exclude\n"))
	write("apptest/helper.go", []byte("package apptest\n"))
	for _, args := range [][]string{
		{"init"},
		{
			"add", "go.mod", "go.sum", "internal/scaffold/starter/.env.example",
			"internal/scaffold/starter/NOT_IN_MANIFEST.txt", "apptest/helper.go",
		},
	} {
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	proxyDir := t.TempDir()
	version := "v0.1.0-test.archive"
	writeCandidateProxy(t, repo, proxyDir, version)
	zipData, err := os.ReadFile(filepath.Join(proxyDir, filepath.FromSlash(escapeModulePath(FrameworkModule)), "@v", version+".zip"))
	if err != nil {
		t.Fatalf("read candidate zip: %v", err)
	}
	reader, err := zip.NewReader(bytes.NewReader(zipData), int64(len(zipData)))
	if err != nil {
		t.Fatalf("open candidate zip: %v", err)
	}
	entries := make(map[string]bool)
	prefix := FrameworkModule + "@" + version + "/"
	for _, entry := range reader.File {
		entries[strings.TrimPrefix(entry.Name, prefix)] = true
	}
	if !entries["internal/scaffold/starter/.env.example"] {
		t.Fatalf("candidate zip missing .env.example: %v", entries)
	}
	for _, forbidden := range []string{
		"internal/scaffold/starter/.env",
		"internal/scaffold/starter/NOT_IN_MANIFEST.txt",
	} {
		if entries[forbidden] {
			t.Fatalf("candidate zip unexpectedly contains %s", forbidden)
		}
	}
	if !entries["apptest/helper.go"] || !entries["go.mod"] {
		t.Fatalf("candidate zip missing tracked module inputs: %v", entries)
	}
}
