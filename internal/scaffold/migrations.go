package scaffold

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var numberedMigrationPattern = regexp.MustCompile(`^([0-9]+)_(.+)\.sql$`)

var starterUsersRequiredTables = []string{
	"profiles",
	"identity_bindings",
	"sessions",
	"outbox_events",
	"progress",
	"river_job",
	"river_queue",
	"user_exports",
}

type existingMigrations struct {
	maxVersion int
	width      int
	versions   map[int][]string
	files      []string
}

func inspectExistingMigrations(dir string) (existingMigrations, error) {
	result := existingMigrations{width: 5, versions: make(map[int][]string)}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("inspect migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		match := numberedMigrationPattern.FindStringSubmatch(entry.Name())
		if match == nil {
			continue
		}
		version, err := strconv.Atoi(match[1])
		if err != nil {
			continue
		}
		if len(match[1]) > result.width {
			result.width = len(match[1])
		}
		if version > result.maxVersion {
			result.maxVersion = version
		}
		result.files = append(result.files, entry.Name())
		result.versions[version] = append(result.versions[version], entry.Name())
	}
	sort.Strings(result.files)
	var duplicates []string
	for version, names := range result.versions {
		if len(names) > 1 {
			sort.Strings(names)
			duplicates = append(duplicates, fmt.Sprintf("%d (%s)", version, strings.Join(names, ", ")))
		}
	}
	if len(duplicates) > 0 {
		sort.Strings(duplicates)
		return result, fmt.Errorf("duplicate migration versions: %s", strings.Join(duplicates, "; "))
	}
	return result, nil
}

func nextMigrationNumber(dir string) (int, int, error) {
	existing, err := inspectExistingMigrations(dir)
	if err != nil {
		return 0, 0, fmt.Errorf("framework: inspect migrations: %w", err)
	}
	return existing.maxVersion + 1, existing.width, nil
}

func migrationVersion(name string) (int64, error) {
	match := numberedMigrationPattern.FindStringSubmatch(filepath.Base(name))
	if match == nil {
		return 0, fmt.Errorf("not a numbered migration: %s", name)
	}
	version, err := strconv.ParseInt(match[1], 10, 64)
	if err != nil {
		return 0, err
	}
	return version, nil
}

func renderedMigrationVersion(files map[string][]byte) (int64, error) {
	var maxVersion int64
	for name := range files {
		if !strings.HasPrefix(name, "internal/db/migrations/") || !strings.HasSuffix(name, ".sql") {
			continue
		}
		match := numberedMigrationPattern.FindStringSubmatch(filepath.Base(name))
		if match == nil {
			continue
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("framework: parse migration version %q: %w", name, err)
		}
		if version > maxVersion {
			maxVersion = version
		}
	}
	return maxVersion, nil
}

func renderMigrationHelper(modulePath string, requiredVersion int64, tables []string) []byte {
	requiredTables := append([]string(nil), tables...)
	sort.Strings(requiredTables)
	checks := []string{"to_regclass('goose_db_version') IS NOT NULL"}
	seen := make(map[string]struct{}, len(requiredTables))
	for _, table := range requiredTables {
		if table == "" || table == "goose_db_version" {
			continue
		}
		if _, exists := seen[table]; exists {
			continue
		}
		seen[table] = struct{}{}
		checks = append(checks, fmt.Sprintf("to_regclass('%s') IS NOT NULL", strings.ReplaceAll(table, "'", "''")))
	}
	var builder strings.Builder
	builder.WriteString("// Package migrations embeds the project's numbered Goose SQL migrations.\n")
	builder.WriteString("package migrations\n\n")
	builder.WriteString("import (\n")
	builder.WriteString("\t\"context\"\n")
	builder.WriteString("\t\"embed\"\n")
	builder.WriteString("\t\"errors\"\n")
	builder.WriteString("\t\"fmt\"\n\n")
	builder.WriteString("\t\"github.com/jackc/pgx/v5/pgxpool\"\n\n")
	builder.WriteString("\t\"github.com/JakeWritesCode/framework/postgres\"\n")
	builder.WriteString(")\n\n")
	builder.WriteString("// Files contains every migration in ascending version order.\n")
	builder.WriteString("//\n//go:embed *.sql\n")
	builder.WriteString("var Files embed.FS\n\n")
	builder.WriteString("// RequiredVersion is the latest schema version serving requires.\n")
	fmt.Fprintf(&builder, "const RequiredVersion int64 = %d\n\n", requiredVersion)
	fmt.Fprintf(&builder, "const requiredTablesSQL = %q\n\n", strings.Join(checks, " AND "))
	builder.WriteString("// Up applies all pending migrations.\n")
	builder.WriteString("func Up(ctx context.Context, pool *pgxpool.Pool) error {\n")
	builder.WriteString("\treturn postgres.Migrate(ctx, pool, Files)\n")
	builder.WriteString("}\n\n")
	builder.WriteString("// Ready verifies the minimum required schema read-only.\n")
	builder.WriteString("func Ready(ctx context.Context, pool *pgxpool.Pool) error {\n")
	builder.WriteString("\tif pool == nil {\n")
	builder.WriteString("\t\treturn errors.New(\"migrations: nil pool\")\n")
	builder.WriteString("\t}\n")
	builder.WriteString("\tvar tablesReady bool\n")
	builder.WriteString("\tif err := pool.QueryRow(ctx, \"SELECT \"+requiredTablesSQL).Scan(&tablesReady); err != nil {\n")
	builder.WriteString("\t\treturn err\n")
	builder.WriteString("\t}\n")
	builder.WriteString("\tif !tablesReady {\n")
	builder.WriteString("\t\treturn errors.New(\"migrations: required tables are missing\")\n")
	builder.WriteString("\t}\n")
	builder.WriteString("\tvar version int64\n")
	builder.WriteString("\tif err := pool.QueryRow(ctx, \"SELECT COALESCE(max(version_id), 0) FROM goose_db_version\").Scan(&version); err != nil {\n")
	builder.WriteString("\t\treturn err\n")
	builder.WriteString("\t}\n")
	builder.WriteString("\tif version < RequiredVersion {\n")
	builder.WriteString("\t\treturn fmt.Errorf(\"migrations: schema version %d is behind required %d\", version, RequiredVersion)\n")
	builder.WriteString("\t}\n")
	builder.WriteString("\treturn nil\n")
	builder.WriteString("}\n")
	return []byte(builder.String())
}

type migrationPackageState struct {
	hasGoFiles bool
	compatible bool
	missing    []string
}

func inspectMigrationPackage(root string) (migrationPackageState, error) {
	dir := filepath.Join(root, "internal", "db", "migrations")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return migrationPackageState{}, nil
	}
	if err != nil {
		return migrationPackageState{}, fmt.Errorf("framework: inspect migrations package: %w", err)
	}
	var state migrationPackageState
	exports := make(map[string]bool)
	packages := make(map[string]bool)
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		state.hasGoFiles = true
		path := filepath.Join(dir, entry.Name())
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return migrationPackageState{}, fmt.Errorf("framework: parse migrations package file %s: %w", entry.Name(), err)
		}
		packages[file.Name.Name] = true
		for _, declaration := range file.Decls {
			switch decl := declaration.(type) {
			case *ast.FuncDecl:
				if decl.Recv == nil && decl.Name.IsExported() {
					exports[decl.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					switch value := spec.(type) {
					case *ast.ValueSpec:
						for _, name := range value.Names {
							if name.IsExported() {
								exports[name.Name] = true
							}
						}
					case *ast.TypeSpec:
						if value.Name.IsExported() {
							exports[value.Name.Name] = true
						}
					}
				}
			}
		}
	}
	if !state.hasGoFiles {
		return state, nil
	}
	if len(packages) != 1 || !packages["migrations"] {
		return state, errors.New("framework: internal/db/migrations must contain one package named migrations")
	}
	for _, required := range []string{"Files", "Up", "Ready"} {
		if !exports[required] {
			state.missing = append(state.missing, required)
		}
	}
	state.compatible = len(state.missing) == 0
	return state, nil
}

func applyMigrationPackage(root, modulePath string, files map[string][]byte, requiredVersion int64, tables []string) error {
	state, err := inspectMigrationPackage(root)
	if err != nil {
		return err
	}
	if state.hasGoFiles {
		if !state.compatible {
			return fmt.Errorf(
				"framework: internal/db/migrations package is missing required exports: %s",
				strings.Join(state.missing, ", "),
			)
		}
		return nil
	}
	files["internal/db/migrations/migrations.go"] = renderMigrationHelper(modulePath, requiredVersion, tables)
	return nil
}
