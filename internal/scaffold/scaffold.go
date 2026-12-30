// Package scaffold installs the tested starter sources into a Go module.
package scaffold

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
)

const (
	// FrameworkModule is the import path of the framework module.
	FrameworkModule = "example.com/you/framework"
	// StarterImportPrefix is the module-local prefix rewritten to the project path.
	StarterImportPrefix = FrameworkModule + "/internal/scaffold/starter"
	// OapiCodegenPackage is the pinned generator tool added to generated modules.
	OapiCodegenPackage = "github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen"
	// OapiCodegenVersion matches the framework's pinned OpenAPI generator.
	OapiCodegenVersion = "v2.8.0"
)

// Migration describes one starter migration allocated into a project.
type Migration struct {
	Source string
	Target string
}

// AddResult reports files written and the host wiring instructions to apply.
type AddResult struct {
	ModulePath string
	Files      []string
	Migrations []Migration
	Wiring     string
}

var migrationFilePattern = regexp.MustCompile(`^([0-9]+)_.*\.sql$`)

type goModInfo struct {
	Module struct {
		Path string `json:"Path"`
	} `json:"Module"`
	Require []struct {
		Path    string `json:"Path"`
		Version string `json:"Version"`
	} `json:"Require"`
	Tool []struct {
		Path string `json:"Path"`
	} `json:"Tool"`
}

// Init installs the users starter in an existing Go module rooted at dir.
// It checks all destination conflicts before writing anything and runs
// go mod tidy so the generated project builds without another CLI invocation.
func Init(ctx context.Context, dir string) error {
	if dir == "" {
		dir = "."
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("resolve project directory: %w", err)
	}
	info, err := readGoMod(ctx, root)
	if err != nil {
		return err
	}
	if err := validateModulePath(info.Module.Path); err != nil {
		return err
	}
	files, err := renderStarter(info.Module.Path)
	if err != nil {
		return err
	}
	if err := preflight(root, files); err != nil {
		return err
	}
	return installFiles(ctx, root, info, files)
}

// AddUsers installs the bundled users app into an existing Go module rooted at
// dir, allocating the next available Goose migration numbers. Hand-written host,
// config, and deployment files are left untouched; host wiring is returned.
func AddUsers(ctx context.Context, dir string) (AddResult, error) {
	var result AddResult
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
	rendered, err := renderStarter(info.Module.Path)
	if err != nil {
		return result, err
	}
	files, migrations, err := planAddUsers(root, rendered)
	if err != nil {
		return result, err
	}
	if err := preflight(root, files); err != nil {
		return result, err
	}
	if err := installFiles(ctx, root, info, files); err != nil {
		return result, err
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	result = AddResult{
		ModulePath: info.Module.Path,
		Files:      names,
		Migrations: migrations,
		Wiring:     addUsersWiring(info.Module.Path, migrations),
	}
	return result, nil
}

func installFiles(ctx context.Context, root string, info goModInfo, files map[string][]byte) error {
	version, err := frameworkVersion(ctx, root, info)
	if err != nil {
		return err
	}

	modPath := filepath.Join(root, "go.mod")
	sumPath := filepath.Join(root, "go.sum")
	originalMod, err := os.ReadFile(modPath)
	if err != nil {
		return fmt.Errorf("read go.mod: %w", err)
	}
	originalSum, sumErr := os.ReadFile(sumPath)
	hadSum := sumErr == nil
	if sumErr != nil && !errors.Is(sumErr, os.ErrNotExist) {
		return fmt.Errorf("read go.sum: %w", sumErr)
	}

	writtenFiles := make([]string, 0, len(files))
	createdDirs := make(map[string]struct{})
	success := false
	defer func() {
		if success {
			return
		}
		for _, written := range writtenFiles {
			_ = os.Remove(written)
		}
		dirs := make([]string, 0, len(createdDirs))
		for createdDir := range createdDirs {
			dirs = append(dirs, createdDir)
		}
		sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
		for _, createdDir := range dirs {
			_ = os.Remove(createdDir)
		}
		_ = os.WriteFile(modPath, originalMod, 0o644)
		if hadSum {
			_ = os.WriteFile(sumPath, originalSum, 0o644)
		} else {
			_ = os.Remove(sumPath)
		}
	}()

	editArgs := []string{"mod", "edit"}
	if !hasRequire(info, FrameworkModule) {
		editArgs = append(editArgs, "-require="+FrameworkModule+"@"+version)
	}
	if !hasTool(info, FrameworkModule+"/cmd/framework") {
		editArgs = append(editArgs, "-tool="+FrameworkModule+"/cmd/framework")
	}
	if !hasRequire(info, OapiCodegenPackageModule()) {
		editArgs = append(editArgs, "-require="+OapiCodegenPackageModule()+"@"+OapiCodegenVersion)
	}
	if !hasTool(info, OapiCodegenPackage) {
		editArgs = append(editArgs, "-tool="+OapiCodegenPackage)
	}
	if len(editArgs) > 2 {
		if err := runGo(ctx, root, editArgs...); err != nil {
			return err
		}
	}

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		target := filepath.Join(root, filepath.FromSlash(name))
		dir := filepath.Dir(target)
		if err := mkdirAllTracked(root, dir, createdDirs); err != nil {
			return fmt.Errorf("create directory for %s: %w", name, err)
		}
		if err := os.WriteFile(target, files[name], 0o644); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
		writtenFiles = append(writtenFiles, target)
	}

	if err := runGo(ctx, root, "mod", "tidy"); err != nil {
		return err
	}
	success = true
	return nil
}

func planAddUsers(root string, rendered map[string][]byte) (map[string][]byte, []Migration, error) {
	files := make(map[string][]byte)
	var migrationSources []string
	for name, data := range rendered {
		switch {
		case strings.HasPrefix(name, "internal/users/"):
			files[name] = data
		case strings.HasPrefix(name, "internal/progress/"):
			files[name] = data
		case name == "internal/db/migrations/migrations.go":
			// handled conditionally below
		case strings.HasPrefix(name, "internal/db/migrations/") && strings.HasSuffix(name, ".sql"):
			migrationSources = append(migrationSources, name)
		}
	}
	sort.Strings(migrationSources)

	migrationsDir := filepath.Join(root, "internal", "db", "migrations")
	next, width, err := nextMigrationNumber(migrationsDir)
	if err != nil {
		return nil, nil, err
	}
	migrations := make([]Migration, 0, len(migrationSources))
	for _, source := range migrationSources {
		base := path.Base(source)
		index := strings.IndexByte(base, '_')
		if index < 0 {
			return nil, nil, fmt.Errorf("framework add: invalid starter migration %q", source)
		}
		suffix := base[index+1:]
		target := fmt.Sprintf("internal/db/migrations/%0*d_%s", width, next, suffix)
		files[target] = rendered[source]
		migrations = append(migrations, Migration{Source: source, Target: target})
		next++
	}

	migrationPackage := filepath.Join(migrationsDir, "migrations.go")
	info, statErr := os.Lstat(migrationPackage)
	switch {
	case errors.Is(statErr, os.ErrNotExist):
		files["internal/db/migrations/migrations.go"] = rendered["internal/db/migrations/migrations.go"]
	case statErr != nil:
		return nil, nil, fmt.Errorf("framework add: inspect migrations.go: %w", statErr)
	case !info.Mode().IsRegular():
		return nil, nil, errors.New("framework add: internal/db/migrations/migrations.go is not a regular file")
	}
	return files, migrations, nil
}

func nextMigrationNumber(dir string) (int, int, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 1, 5, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("framework add: inspect migrations: %w", err)
	}
	maxVersion := 0
	width := 5
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		match := migrationFilePattern.FindStringSubmatch(entry.Name())
		if match == nil {
			continue
		}
		version, err := strconv.Atoi(match[1])
		if err != nil {
			continue
		}
		if len(match[1]) > width {
			width = len(match[1])
		}
		if version > maxVersion {
			maxVersion = version
		}
	}
	return maxVersion + 1, width, nil
}

func addUsersWiring(modulePath string, migrations []Migration) string {
	var builder strings.Builder
	builder.WriteString("Added users app. Hand-written host, config, and deployment files were left untouched.\n\n")
	builder.WriteString("Migrations added:\n")
	for _, migration := range migrations {
		builder.WriteString("  " + migration.Target + "\n")
	}
	builder.WriteString("\nHost wiring changes:\n")
	builder.WriteString("\nImports:\n")
	builder.WriteString("  \"example.com/you/framework/identity\"\n")
	builder.WriteString("  \"example.com/you/framework/outbox\"\n")
	builder.WriteString("  \"" + modulePath + "/internal/db/migrations\"\n")
	builder.WriteString("  \"" + modulePath + "/internal/users\"\n")
	builder.WriteString("\nDatabase and readiness:\n")
	builder.WriteString("  migrations.Up(ctx, pool)\n")
	builder.WriteString("  migrations.Ready(ctx, pool)\n")
	builder.WriteString("\nConfig:\n")
	builder.WriteString("  add outbox.Config settings (OUTBOX_MODE, OUTBOX_LOCAL_RETENTION, relay settings)\n")
	builder.WriteString("  schedule an outbox.Relay worker in the host lifetime if events should be delivered\n")
	builder.WriteString("\nApp construction and registration:\n")
	builder.WriteString("  usersApp, err := users.New(pool, users.Config{\n")
	builder.WriteString("      Credentials: identity.BrowserAndAPICredentials(services.Browser, services.Access),\n")
	builder.WriteString("      Outbox:      cfg.Outbox,\n")
	builder.WriteString("  })\n")
	builder.WriteString("  if err != nil {\n")
	builder.WriteString("      return err\n")
	builder.WriteString("  }\n")
	builder.WriteString("  services.Browser.SetAccounts(usersApp.Accounts())\n")
	builder.WriteString("  services.Access.SetAccounts(usersApp.Accounts())\n")
	builder.WriteString("  services.Browser.Routes(router)\n")
	builder.WriteString("  usersApp.Routes(router)\n")
	builder.WriteString("  usersApp.RegisterTools(mcpServer)\n")
	builder.WriteString("\nSee docs/guides/adding-a-field.md for regenerating bindings after adding a field.\n")
	return builder.String()
}

// OapiCodegenPackageModule returns the module path for the generator tool.
func OapiCodegenPackageModule() string {
	return "github.com/oapi-codegen/oapi-codegen/v2"
}

func readGoMod(ctx context.Context, dir string) (goModInfo, error) {
	var info goModInfo
	if _, err := os.Stat(filepath.Join(dir, "go.mod")); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return info, errors.New("framework init: go.mod not found; run go mod init first")
		}
		return info, fmt.Errorf("framework init: inspect go.mod: %w", err)
	}
	out, err := outputGo(ctx, dir, "mod", "edit", "-json")
	if err != nil {
		return info, err
	}
	if err := json.Unmarshal(out, &info); err != nil {
		return info, fmt.Errorf("framework init: parse go.mod metadata: %w", err)
	}
	if info.Module.Path == "" {
		return info, errors.New("framework init: go.mod has no module path")
	}
	return info, nil
}

func validateModulePath(path string) error {
	if path == "" || strings.ContainsAny(path, " \t\r\n\"'`") {
		return fmt.Errorf("framework init: invalid module path %q", path)
	}
	return nil
}

func hasRequire(info goModInfo, path string) bool {
	for _, require := range info.Require {
		if require.Path == path && require.Version != "" {
			return true
		}
	}
	return false
}

func hasTool(info goModInfo, path string) bool {
	for _, tool := range info.Tool {
		if tool.Path == path {
			return true
		}
	}
	return false
}

func frameworkVersion(ctx context.Context, dir string, info goModInfo) (string, error) {
	for _, require := range info.Require {
		if require.Path == FrameworkModule && require.Version != "" {
			return require.Version, nil
		}
	}
	// A fresh project has no framework requirement yet. Ask the configured
	// module proxy for a version before falling back to build metadata; direct
	// source builds report a dirty pseudo-version that is not in a local proxy.
	out, err := outputGo(ctx, dir, "list", "-m", "-versions", "-json", FrameworkModule)
	if err == nil {
		var listed struct {
			Versions []string `json:"Versions"`
		}
		if json.Unmarshal(out, &listed) == nil && len(listed.Versions) > 0 {
			return listed.Versions[len(listed.Versions)-1], nil
		}
	}
	if build, ok := debug.ReadBuildInfo(); ok {
		mainPath := build.Main.Path
		version := build.Main.Version
		if (mainPath == FrameworkModule || strings.HasPrefix(mainPath, FrameworkModule+"/")) &&
			strings.HasPrefix(version, "v") && !strings.Contains(version, "dirty") {
			return version, nil
		}
	}
	// A direct source build may have no published version metadata.
	// v0.0.0 is the conventional unpublished candidate.
	return "v0.0.0", nil
}

func renderStarter(modulePath string) (map[string][]byte, error) {
	files := make(map[string][]byte, len(starterManifest))
	oldPrefix := []byte(StarterImportPrefix)
	newPrefix := []byte(modulePath)
	for _, source := range starterManifest {
		rel := strings.TrimPrefix(source, "starter/")
		if rel == source || rel == "" {
			return nil, fmt.Errorf("framework init: invalid starter path %q", source)
		}
		clean := filepath.ToSlash(filepath.Clean(rel))
		if clean == "." || strings.HasPrefix(clean, "../") || clean != rel {
			return nil, fmt.Errorf("framework init: unsafe starter path %q", source)
		}
		data, err := fs.ReadFile(starterFS, source)
		if err != nil {
			return nil, fmt.Errorf("framework init: read starter %s: %w", source, err)
		}
		data = bytes.ReplaceAll(data, oldPrefix, newPrefix)
		files[rel] = data
	}
	return files, nil
}

func preflight(root string, files map[string][]byte) error {
	var conflicts []string
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		target := filepath.Join(root, filepath.FromSlash(name))
		if _, err := os.Lstat(target); err == nil {
			conflicts = append(conflicts, name)
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("framework init: inspect %s: %w", name, err)
		}
		for parent := filepath.Dir(target); parent != root && strings.HasPrefix(parent, root+string(os.PathSeparator)); parent = filepath.Dir(parent) {
			info, err := os.Stat(parent)
			if err == nil && !info.IsDir() {
				conflicts = append(conflicts, name)
				break
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("framework init: inspect %s: %w", name, err)
			}
		}
	}
	if len(conflicts) > 0 {
		return fmt.Errorf("framework init: refusing to overwrite existing files: %s", strings.Join(conflicts, ", "))
	}
	return nil
}

func mkdirAllTracked(root, dir string, created map[string]struct{}) error {
	if dir == root || dir == "." || dir == "" {
		return nil
	}
	if info, err := os.Stat(dir); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", dir)
		}
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for current := dir; current != root && strings.HasPrefix(current, root+string(os.PathSeparator)); current = filepath.Dir(current) {
		created[current] = struct{}{}
	}
	return nil
}

func outputGo(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		message := strings.TrimSpace(string(out))
		if message != "" {
			return nil, fmt.Errorf("go %s: %w: %s", strings.Join(args, " "), err, message)
		}
		return nil, fmt.Errorf("go %s: %w", strings.Join(args, " "), err)
	}
	return out, nil
}

func runGo(ctx context.Context, dir string, args ...string) error {
	_, err := outputGo(ctx, dir, args...)
	return err
}
