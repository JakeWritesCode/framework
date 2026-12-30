package scaffold

import (
	"bytes"
	"context"
	"io/fs"
	"os"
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
		"starter/compose.test.yaml",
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
		"starter/compose.yaml",
		"starter/internal/users/internal/ingress/api/api.gen.go",
		"starter/internal/users/events/testdata/users_deleted_v1.json",
	} {
		if _, ok := manifest[required]; !ok {
			t.Errorf("required starter file %q is missing from manifest", required)
		}
	}
}

func TestRenderStarterRewritesProjectImportsOnly(t *testing.T) {
	files, err := renderStarter("example.com/orchard")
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
	if !strings.Contains(app, `"example.com/you/framework/identity"`) {
		t.Errorf("app.go missing retained framework import:\n%s", app)
	}
	host := string(files["cmd/server/host.go"])
	if !strings.Contains(host, `"example.com/orchard/internal/config"`) {
		t.Errorf("host.go missing rewritten config import:\n%s", host)
	}
	for _, frameworkImport := range []string{
		`"example.com/you/framework/identity"`,
		`"example.com/you/framework/outbox"`,
		`"example.com/you/framework/postgres"`,
		`"example.com/you/framework/telemetry"`,
	} {
		if !strings.Contains(host, frameworkImport) {
			t.Errorf("host.go missing retained framework import %s", frameworkImport)
		}
	}
	compose := string(files["compose.yaml"])
	if strings.Index(compose, "\n  rabbitmq:") > strings.Index(compose, "\nvolumes:") {
		t.Errorf("compose.yaml rabbitmq service is not under services:\n%s", compose)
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

func TestInitRequiresModule(t *testing.T) {
	root := t.TempDir()
	err := Init(context.Background(), root)
	if err == nil || !strings.Contains(err.Error(), "go.mod not found") {
		t.Fatalf("Init without go.mod error = %v", err)
	}
}
