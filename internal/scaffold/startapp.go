package scaffold

import (
	"context"
	"errors"
	"fmt"
	"go/format"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// StartAppResult reports files written and host wiring for a new app.
type StartAppResult struct {
	ModulePath string
	Name       string
	Files      []string
	Migration  Migration
	Wiring     string
}

var goKeywords = map[string]struct{}{
	"break":       {},
	"case":        {},
	"chan":        {},
	"const":       {},
	"continue":    {},
	"default":     {},
	"defer":       {},
	"else":        {},
	"fallthrough": {},
	"for":         {},
	"func":        {},
	"go":          {},
	"goto":        {},
	"if":          {},
	"import":      {},
	"interface":   {},
	"map":         {},
	"package":     {},
	"range":       {},
	"return":      {},
	"select":      {},
	"struct":      {},
	"switch":      {},
	"type":        {},
	"var":         {},
}

// StartApp creates an editable blank app under internal/<name> in an existing
// Go module rooted at dir. It leaves hand-written host files untouched and
// returns the wiring instructions to apply.
func StartApp(ctx context.Context, dir, name string) (StartAppResult, error) {
	var result StartAppResult
	if err := validateAppName(name); err != nil {
		return result, err
	}
	if dir == "" {
		dir = "."
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return result, fmt.Errorf("resolve project directory: %w", err)
	}
	info, err := readGoMod(ctx, root)
	if err != nil {
		return result, err
	}
	if err := validateModulePath(info.Module.Path); err != nil {
		return result, err
	}
	appDir := filepath.Join(root, "internal", name)
	if _, err := os.Lstat(appDir); err == nil {
		return result, fmt.Errorf("framework startapp: internal/%s already exists", name)
	} else if !errors.Is(err, os.ErrNotExist) {
		return result, fmt.Errorf("framework startapp: inspect internal/%s: %w", name, err)
	}

	files, migrationSource, err := renderAppTemplate(info.Module.Path, name)
	if err != nil {
		return result, err
	}
	migrationsDir := filepath.Join(root, "internal", "db", "migrations")
	next, width, err := nextMigrationNumber(migrationsDir)
	if err != nil {
		return result, err
	}
	migrationTarget := fmt.Sprintf("internal/db/migrations/%0*d_%s.sql", width, next, name)
	files[migrationTarget] = migrationSource
	if err := applyMigrationPackage(root, info.Module.Path, files, int64(next), nil); err != nil {
		return result, err
	}
	if err := preflight(root, files); err != nil {
		return result, err
	}
	if err := installFiles(ctx, root, info, files); err != nil {
		return result, err
	}
	names := make([]string, 0, len(files))
	for target := range files {
		names = append(names, target)
	}
	sort.Strings(names)
	migration := Migration{Source: appTemplateMigrationSource(), Target: migrationTarget}
	result = StartAppResult{
		ModulePath: info.Module.Path,
		Name:       name,
		Files:      names,
		Migration:  migration,
		Wiring:     startAppWiring(info.Module.Path, name, migrationTarget),
	}
	return result, nil
}

func validateAppName(name string) error {
	if name == "" {
		return errors.New("framework startapp: app name is required")
	}
	if name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("framework startapp: %q must be a single package name, not a path", name)
	}
	if _, keyword := goKeywords[name]; keyword {
		return fmt.Errorf("framework startapp: %q is a Go keyword", name)
	}
	if name == "main" {
		return errors.New(`framework startapp: "main" is not an importable package name`)
	}
	if name == "vendor" || name == "internal" || name == "testdata" {
		return fmt.Errorf("framework startapp: %q is a reserved Go directory name", name)
	}
	for index := 0; index < len(name); index++ {
		ch := name[index]
		if index == 0 {
			if ch < 'a' || ch > 'z' {
				return fmt.Errorf("framework startapp: %q must start with a lowercase letter", name)
			}
			continue
		}
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' {
			continue
		}
		return fmt.Errorf("framework startapp: %q must be a single lowercase Go package name", name)
	}
	return nil
}

func renderAppTemplate(modulePath, name string) (map[string][]byte, []byte, error) {
	exported := strings.ToUpper(name[:1]) + name[1:]
	replacer := strings.NewReplacer(
		"__MODULE__", modulePath,
		"__NAME__", name,
		"__EXPORTED__", exported,
	)
	files := make(map[string][]byte)
	var migration []byte
	for _, entry := range appTemplateManifest {
		data, err := fs.ReadFile(appTemplateFS, entry.Source)
		if err != nil {
			return nil, nil, fmt.Errorf("framework startapp: read template %s: %w", entry.Source, err)
		}
		rendered := []byte(replacer.Replace(string(data)))
		if entry.Migration {
			migration = rendered
			continue
		}
		target := replacer.Replace(entry.Target)
		if _, duplicate := files[target]; duplicate {
			return nil, nil, fmt.Errorf("framework startapp: duplicate template target %s", target)
		}
		if strings.HasSuffix(target, ".go") && !strings.HasSuffix(target, ".gen.go") {
			formatted, formatErr := format.Source(rendered)
			if formatErr != nil {
				return nil, nil, fmt.Errorf("framework startapp: format %s: %w", target, formatErr)
			}
			rendered = formatted
		}
		files[target] = rendered
	}
	if len(migration) == 0 {
		return nil, nil, errors.New("framework startapp: migration template is missing")
	}
	return files, migration, nil
}

func appTemplateMigrationSource() string {
	for _, entry := range appTemplateManifest {
		if entry.Migration {
			return entry.Source
		}
	}
	return ""
}

func startAppWiring(modulePath, name, migrationTarget string) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "Added %s app in internal/%s.\n\n", name, name)
	builder.WriteString("Migration added:\n")
	builder.WriteString("  " + migrationTarget + "\n")
	builder.WriteString("\nHost wiring changes (hand-written host files were left untouched):\n")
	builder.WriteString("\nImports in cmd/server/host_setup.go:\n")
	builder.WriteString("  \"" + modulePath + "/internal/" + name + "\"\n")
	builder.WriteString("\nConstruction in buildRouter, after usersApp accounts are wired:\n")
	fmt.Fprintf(&builder, "  %sApp, err := %s.New(h.pool, %s.Config{\n", name, name, name)
	builder.WriteString("      Credentials: identity.BrowserAndAPICredentials(services.Browser, services.Access),\n")
	builder.WriteString("  })\n")
	builder.WriteString("  if err != nil {\n")
	builder.WriteString("      return nil, fmt.Errorf(\"create " + name + " app: %w\", err)\n")
	builder.WriteString("  }\n")
	fmt.Fprintf(&builder, "\nHTTP in buildRouter, after usersApp.Routes(router):\n")
	fmt.Fprintf(&builder, "  %sApp.Routes(router)\n", name)
	builder.WriteString("\nMCP in buildRouter, after usersApp.RegisterTools(mcpServer):\n")
	fmt.Fprintf(&builder, "  %sApp.RegisterTools(mcpServer)\n", name)
	builder.WriteString("\nMigrations and readiness:\n")
	builder.WriteString("  cmd/server migrate runs migrations.Up(ctx, pool); /readyz checks migrations.Ready(ctx, pool).\n")
	builder.WriteString("  Update project migration readiness requirements if this app adds required tables.\n")
	builder.WriteString("\nSee the framework guide docs/guides/adding-a-field.md for adding a field, regenerating bindings and testing it.\n")
	return builder.String()
}
