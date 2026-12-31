package scaffold

import "embed"

// starterFS embeds the explicit list of files copied into a project. Keep this
// list in sync with starterManifest; tests verify that no other file is packaged.
//
//go:embed all:starter/.env.example
//go:embed starter/.golangci.yml
//go:embed starter/.github/workflows/ci.yml
//go:embed starter/Makefile
//go:embed starter/compose.test.yaml
//go:embed starter/cmd/server/compose_smoke_test.go
//go:embed starter/.dockerignore
//go:embed starter/Dockerfile
//go:embed starter/cmd/server/host.go
//go:embed starter/cmd/server/host_setup.go
//go:embed starter/cmd/server/host_test.go
//go:embed starter/cmd/server/main.go
//go:embed starter/cmd/server/jobs_test.go
//go:embed starter/cmd/server/main_test.go
//go:embed starter/cmd/server/worker.go
//go:embed starter/cmd/server/worker_test.go
//go:embed starter/compose.yaml
//go:embed starter/deploy/logto/README.md
//go:embed starter/deploy/logto/compose.yaml
//go:embed starter/internal/config/config.go
//go:embed starter/internal/config/config_test.go
//go:embed starter/internal/db/migrations/00001_users.sql
//go:embed starter/internal/db/migrations/00002_sessions.sql
//go:embed starter/internal/db/migrations/00003_outbox.sql
//go:embed starter/internal/db/migrations/00004_progress.sql
//go:embed starter/internal/db/migrations/00005_outbox_transport_retries.sql
//go:embed starter/internal/db/migrations/00006_river.sql
//go:embed starter/internal/db/migrations/00007_user_exports.sql
//go:embed starter/internal/db/migrations/00008_user_export_failed.sql
//go:embed starter/internal/db/migrations/migrations.go
//go:embed starter/internal/progress/app.go
//go:embed starter/internal/progress/delivery_test.go
//go:embed starter/internal/users/app.go
//go:embed starter/internal/users/events/testdata/users_deleted_v1.json
//go:embed starter/internal/users/events/users_deleted_v1.go
//go:embed starter/internal/users/events/users_deleted_v1_test.go
//go:embed starter/internal/users/internal/domain/accounts.go
//go:embed starter/internal/users/internal/domain/delete_test.go
//go:embed starter/internal/users/internal/domain/export.go
//go:embed starter/internal/users/internal/domain/profile.go
//go:embed starter/internal/users/internal/ingress/api/api.gen.go
//go:embed starter/internal/users/internal/ingress/api/api.go
//go:embed starter/internal/users/internal/ingress/api/oapi-codegen.yaml
//go:embed starter/internal/users/internal/ingress/auth_test.go
//go:embed starter/internal/users/internal/ingress/http.go
//go:embed starter/internal/users/internal/ingress/jobs.go
//go:embed starter/internal/users/internal/ingress/mcp.go
//go:embed starter/internal/users/internal/ingress/middleware.go
//go:embed starter/internal/users/internal/ingress/problem.go
//go:embed starter/internal/users/internal/jobs/export.go
//go:embed starter/internal/users/internal/store/accounts.go
//go:embed starter/internal/users/internal/store/exports.go
//go:embed starter/internal/users/internal/store/store.go
//go:embed starter/internal/users/openapi.yaml
//go:embed starter/internal/users/users_test.go
//go:embed starter/ops/README.md
//go:embed starter/ops/alloy/config.alloy
//go:embed starter/ops/prometheus/scrape.yml
//go:embed starter/ops/grafana/provisioning/dashboards/dashboards.yaml
//go:embed starter/ops/grafana/provisioning/datasources/datasources.yaml
//go:embed starter/ops/grafana/dashboards/api.json
//go:embed starter/ops/grafana/dashboards/background.json
var starterFS embed.FS

// starterManifest is the explicit source list for generated projects. Release
// and developer files are intentionally absent.
var starterManifest = []string{
	"starter/.env.example",
	"starter/.golangci.yml",
	"starter/.github/workflows/ci.yml",
	"starter/Makefile",
	"starter/compose.test.yaml",
	"starter/cmd/server/compose_smoke_test.go",
	"starter/ops/README.md",
	"starter/ops/alloy/config.alloy",
	"starter/ops/prometheus/scrape.yml",
	"starter/ops/grafana/provisioning/dashboards/dashboards.yaml",
	"starter/ops/grafana/provisioning/datasources/datasources.yaml",
	"starter/ops/grafana/dashboards/api.json",
	"starter/ops/grafana/dashboards/background.json",
	"starter/.dockerignore",
	"starter/Dockerfile",
	"starter/cmd/server/host.go",
	"starter/cmd/server/host_setup.go",
	"starter/cmd/server/host_test.go",
	"starter/cmd/server/main.go",
	"starter/cmd/server/jobs_test.go",
	"starter/cmd/server/main_test.go",
	"starter/cmd/server/worker.go",
	"starter/cmd/server/worker_test.go",
	"starter/compose.yaml",
	"starter/deploy/logto/README.md",
	"starter/deploy/logto/compose.yaml",
	"starter/internal/config/config.go",
	"starter/internal/config/config_test.go",
	"starter/internal/db/migrations/00001_users.sql",
	"starter/internal/db/migrations/00002_sessions.sql",
	"starter/internal/db/migrations/00003_outbox.sql",
	"starter/internal/db/migrations/00004_progress.sql",
	"starter/internal/db/migrations/00005_outbox_transport_retries.sql",
	"starter/internal/db/migrations/00006_river.sql",
	"starter/internal/db/migrations/00007_user_exports.sql",
	"starter/internal/db/migrations/00008_user_export_failed.sql",
	"starter/internal/db/migrations/migrations.go",
	"starter/internal/progress/app.go",
	"starter/internal/progress/delivery_test.go",
	"starter/internal/users/app.go",
	"starter/internal/users/events/testdata/users_deleted_v1.json",
	"starter/internal/users/events/users_deleted_v1.go",
	"starter/internal/users/events/users_deleted_v1_test.go",
	"starter/internal/users/internal/domain/accounts.go",
	"starter/internal/users/internal/domain/delete_test.go",
	"starter/internal/users/internal/domain/export.go",
	"starter/internal/users/internal/domain/profile.go",
	"starter/internal/users/internal/ingress/api/api.gen.go",
	"starter/internal/users/internal/ingress/api/api.go",
	"starter/internal/users/internal/ingress/api/oapi-codegen.yaml",
	"starter/internal/users/internal/ingress/auth_test.go",
	"starter/internal/users/internal/ingress/http.go",
	"starter/internal/users/internal/ingress/jobs.go",
	"starter/internal/users/internal/ingress/mcp.go",
	"starter/internal/users/internal/ingress/middleware.go",
	"starter/internal/users/internal/ingress/problem.go",
	"starter/internal/users/internal/jobs/export.go",
	"starter/internal/users/internal/store/accounts.go",
	"starter/internal/users/internal/store/exports.go",
	"starter/internal/users/internal/store/store.go",
	"starter/internal/users/openapi.yaml",
	"starter/internal/users/users_test.go",
}
