// Package scaffold installs the tested starter sources into a Go module.
package scaffold

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
)

const (
	// FrameworkModule is the import path of the framework module.
	FrameworkModule = "github.com/JakeWritesCode/framework"
	// StarterImportPrefix is the module-local prefix rewritten to the project path.
	StarterImportPrefix = FrameworkModule + "/internal/scaffold/starter"
	// OapiCodegenPackage is the pinned generator tool added to generated modules.
	OapiCodegenPackage = "github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen"
	// OapiCodegenVersion matches the framework's pinned OpenAPI generator.
	OapiCodegenVersion = "v2.8.0"
	// GolangciLintPackage is the pinned linter/formatter tool added to generated modules.
	GolangciLintPackage = "github.com/golangci/golangci-lint/v2/cmd/golangci-lint"
	// GolangciLintVersion matches the framework's pinned linter.
	GolangciLintVersion = "v2.13.1"
	// ActionlintPackage is the pinned workflow linter added to generated modules.
	ActionlintPackage = "github.com/rhysd/actionlint/cmd/actionlint"
	// ActionlintVersion matches the framework's pinned workflow linter.
	ActionlintVersion = "v1.7.7"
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

type goModInfo struct {
	Go     string `json:"Go"`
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
	migrationsDir := filepath.Join(root, "internal", "db", "migrations")
	existing, err := inspectExistingMigrations(migrationsDir)
	if err != nil {
		return fmt.Errorf("framework init: %w", err)
	}
	if len(existing.files) > 0 {
		return fmt.Errorf(
			"framework init: project already has numbered migrations (%s); use go tool framework add users to allocate the next migration numbers",
			strings.Join(existing.files, ", "),
		)
	}
	goVersion, err := starterGoVersion(info)
	if err != nil {
		return err
	}
	files, err := renderStarter(info.Module.Path, goVersion)
	if err != nil {
		return err
	}
	requiredVersion, err := renderedMigrationVersion(files)
	if err != nil {
		return err
	}
	if err := applyMigrationPackage(root, info.Module.Path, files, requiredVersion, starterUsersRequiredTables); err != nil {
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
	goVersion, err := starterGoVersion(info)
	if err != nil {
		return result, err
	}
	rendered, err := renderStarter(info.Module.Path, goVersion)
	if err != nil {
		return result, err
	}
	files, migrations, err := planAddUsers(root, rendered)
	if err != nil {
		return result, err
	}
	requiredVersion := int64(0)
	for _, migration := range migrations {
		if version, parseErr := migrationVersion(migration.Target); parseErr == nil && version > requiredVersion {
			requiredVersion = version
		}
	}
	if err := applyMigrationPackage(root, info.Module.Path, files, requiredVersion, starterUsersRequiredTables); err != nil {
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
	ignorePath := filepath.Join(root, ".gitignore")
	originalIgnore, ignoreErr := os.ReadFile(ignorePath)
	hadIgnore := ignoreErr == nil
	ignoreMode := os.FileMode(0o644)
	if ignoreErr == nil {
		if info, statErr := os.Stat(ignorePath); statErr == nil {
			ignoreMode = info.Mode().Perm()
		}
	} else if !errors.Is(ignoreErr, os.ErrNotExist) {
		return fmt.Errorf("read .gitignore: %w", ignoreErr)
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
		if hadIgnore {
			_ = os.WriteFile(ignorePath, originalIgnore, ignoreMode)
		} else {
			_ = os.Remove(ignorePath)
		}
	}()

	if err := ensureEnvIgnored(root); err != nil {
		return err
	}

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
	if !hasRequire(info, GolangciLintPackageModule()) {
		editArgs = append(editArgs, "-require="+GolangciLintPackageModule()+"@"+GolangciLintVersion)
	}
	if !hasTool(info, GolangciLintPackage) {
		editArgs = append(editArgs, "-tool="+GolangciLintPackage)
	}
	if !hasRequire(info, ActionlintPackageModule()) {
		editArgs = append(editArgs, "-require="+ActionlintPackageModule()+"@"+ActionlintVersion)
	}
	if !hasTool(info, ActionlintPackage) {
		editArgs = append(editArgs, "-tool="+ActionlintPackage)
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
		if err := writeFileExclusive(target, files[name], &writtenFiles); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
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

	return files, migrations, nil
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
	builder.WriteString("  \"github.com/JakeWritesCode/framework/identity\"\n")
	builder.WriteString("  \"github.com/JakeWritesCode/framework/jobs\"\n")
	builder.WriteString("  \"github.com/JakeWritesCode/framework/outbox\"\n")
	builder.WriteString("  \"" + modulePath + "/internal/db/migrations\"\n")
	builder.WriteString("  \"" + modulePath + "/internal/users\"\n")
	builder.WriteString("\nDatabase and readiness:\n")
	builder.WriteString("  migrations.Up(ctx, pool)\n")
	builder.WriteString("  migrations.Ready(ctx, pool)\n")
	builder.WriteString("\nConfig:\n")
	builder.WriteString("  add outbox.Config settings (OUTBOX_MODE, OUTBOX_LOCAL_RETENTION, relay settings)\n")
	builder.WriteString("  schedule an outbox.Relay pass in the API host lifetime if events should be delivered\n")
	builder.WriteString("  add worker settings and register progressApp.RegisterListeners in the worker host\n")
	builder.WriteString("  pass progress.App.RegisterListeners to the worker consumer registry (Rabbit optional)\n")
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
	builder.WriteString("\nJobs (River):\n")
	builder.WriteString("  jobRegistry := jobs.NewRegistry()\n")
	builder.WriteString("  usersApp.RegisterJobs(jobRegistry.Register)\n")
	builder.WriteString("  jobClient, err := jobs.NewInsertClient(pool, jobRegistry)\n")
	builder.WriteString("  if err != nil {\n")
	builder.WriteString("      return err\n")
	builder.WriteString("  }\n")
	builder.WriteString("  usersApp.SetJobs(jobClient)\n")
	builder.WriteString("  // In the worker host, construct usersApp and call usersApp.RegisterJobs(jobRegistry.Register)\n")
	builder.WriteString("  // before jobs.NewClient(pool, jobRegistry, logger, jobMetrics).\n")
	builder.WriteString("\nSee docs/guides/adding-a-field.md for regenerating bindings and docs/guides/background-jobs.md for jobs.\n")
	return builder.String()
}

// OapiCodegenPackageModule returns the module path for the generator tool.
func OapiCodegenPackageModule() string {
	return "github.com/oapi-codegen/oapi-codegen/v2"
}

// GolangciLintPackageModule returns the module path for the linter tool.
func GolangciLintPackageModule() string {
	return "github.com/golangci/golangci-lint/v2"
}

// ActionlintPackageModule returns the module path for the workflow lint tool.
func ActionlintPackageModule() string {
	return "github.com/rhysd/actionlint"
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

// starterGoVersion reads the Go version declared by the target module so the
// starter Dockerfile and Makefile match go.mod whatever toolchain created it.
func starterGoVersion(info goModInfo) (string, error) {
	version := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(info.Go), "go"))
	if version == "" {
		version = strings.TrimSpace(strings.TrimPrefix(runtime.Version(), "go"))
	}
	if version == "" || strings.ContainsAny(version, " \t\r\n\"'`/") {
		return "", fmt.Errorf("framework init: invalid go.mod Go version %q", info.Go)
	}
	return version, nil
}

func renderStarter(modulePath, goVersion string) (map[string][]byte, error) {
	files := make(map[string][]byte, len(starterManifest))
	oldPrefix := []byte(StarterImportPrefix)
	newPrefix := []byte(modulePath)
	goVersionPlaceholder := []byte("{{GO_VERSION}}")
	goVersionValue := []byte(goVersion)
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
		data = bytes.ReplaceAll(data, goVersionPlaceholder, goVersionValue)
		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, ".gen.go") {
			formatted, formatErr := format.Source(data)
			if formatErr != nil {
				return nil, fmt.Errorf("framework init: format %s: %w", rel, formatErr)
			}
			data = formatted
		}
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
	info, err := os.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var missing []string
	for current := dir; ; current = filepath.Dir(current) {
		info, statErr := os.Stat(current)
		if statErr == nil {
			if !info.IsDir() {
				return fmt.Errorf("%s is not a directory", current)
			}
			break
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		missing = append(missing, current)
		if current == root || current == filepath.Dir(current) {
			break
		}
	}
	for index := len(missing) - 1; index >= 0; index-- {
		path := missing[index]
		if err := os.Mkdir(path, 0o755); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return err
		}
		created[path] = struct{}{}
	}
	return nil
}

func writeFileExclusive(target string, data []byte, written *[]string) error {
	file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	*written = append(*written, target)
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func ensureEnvIgnored(root string) error {
	path := filepath.Join(root, ".gitignore")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return os.WriteFile(path, []byte(".env\n"), 0o644)
	}
	if err != nil {
		return fmt.Errorf("read .gitignore: %w", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == ".env" || line == "/.env" {
			return nil
		}
	}
	mode := os.FileMode(0o644)
	if info, statErr := os.Stat(path); statErr == nil {
		mode = info.Mode().Perm()
	}
	updated := append([]byte(nil), data...)
	if len(updated) > 0 && updated[len(updated)-1] != '\n' {
		updated = append(updated, '\n')
	}
	updated = append(updated, []byte(".env\n")...)
	if err := os.WriteFile(path, updated, mode); err != nil {
		return fmt.Errorf("update .gitignore: %w", err)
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
