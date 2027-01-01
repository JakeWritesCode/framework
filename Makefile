SHELL := /bin/sh
export GOTOOLCHAIN := go1.26.12
GENERATED_API := internal/scaffold/starter/internal/users/internal/ingress/api/api.gen.go

.PHONY: check check-ci check-generated generate prepare-test-modules test-postgres test-redis test-rabbit test-starter test-compose test-ops

check:
	go build ./...
	go tool golangci-lint run ./...
	go tool golangci-lint fmt --diff ./...
	$(MAKE) check-generated
	go test -race ./...

check-ci:
	go tool actionlint -no-color .github/workflows/ci.yml internal/scaffold/starter/.github/workflows/ci.yml

generate:
	go generate ./...

check-generated:
	@set -eu; \
	tmp=$$(mktemp); \
	trap 'cp "$$tmp" "$(GENERATED_API)" 2>/dev/null || true; rm -f "$$tmp"' EXIT INT TERM; \
	cp "$(GENERATED_API)" "$$tmp"; \
	if ! go generate ./...; then \
		echo "OpenAPI generation failed" >&2; \
		exit 1; \
	fi; \
	if ! cmp -s "$(GENERATED_API)" "$$tmp"; then \
		echo "OpenAPI bindings are stale; run make generate" >&2; \
		exit 1; \
	fi

prepare-test-modules:
	@go mod tidy -diff

test-postgres:
	@set -eu; \
	project="framework-test-$$(date +%s)-$$$$"; \
	compose() { docker compose -f compose.test.yaml -p "$$project" "$$@"; }; \
	trap 'compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT INT TERM; \
	compose up -d --wait postgres; \
	port=$$(compose port postgres 5432 | awk -F: '{print $$NF}'); \
	test -n "$$port" || { echo "postgres test port not found" >&2; exit 1; }; \
	FRAMEWORK_REQUIRE_POSTGRES=1 \
	FRAMEWORK_TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$$port/postgres?sslmode=disable" \
	go test -race -count=1 ./...

test-redis:
	@set -eu; \
	project="framework-test-$$(date +%s)-$$$$"; \
	compose() { docker compose -f compose.test.yaml -p "$$project" "$$@"; }; \
	trap 'compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT INT TERM; \
	compose up -d --wait redis; \
	port=$$(compose port redis 6379 | awk -F: '{print $$NF}'); \
	test -n "$$port" || { echo "redis test port not found" >&2; exit 1; }; \
	FRAMEWORK_REQUIRE_REDIS=1 \
	FRAMEWORK_TEST_REDIS_URL="redis://127.0.0.1:$$port/0" \
	go test -race -count=1 ./redis/... ./ratelimit/...

test-rabbit:
	@set -eu; \
	project="framework-test-$$(date +%s)-$$$$"; \
	compose() { docker compose -f compose.test.yaml -p "$$project" "$$@"; }; \
	trap 'compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT INT TERM; \
	compose up -d --wait postgres rabbitmq; \
	port=$$(compose port postgres 5432 | awk -F: '{print $$NF}'); \
	rabbit_port=$$(compose port rabbitmq 5672 | awk -F: '{print $$NF}'); \
	test -n "$$port" || { echo "postgres test port not found" >&2; exit 1; }; \
	test -n "$$rabbit_port" || { echo "rabbitmq test port not found" >&2; exit 1; }; \
	FRAMEWORK_REQUIRE_POSTGRES=1 \
	FRAMEWORK_REQUIRE_RABBIT=1 \
	FRAMEWORK_TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$$port/postgres?sslmode=disable" \
	FRAMEWORK_TEST_RABBIT_URL="amqp://framework:framework@127.0.0.1:$$rabbit_port/" \
	go test -race -count=1 ./...

test-starter: prepare-test-modules
	@set -eu; \
	project="framework-test-$$(date +%s)-$$$$"; \
	compose() { docker compose -f compose.test.yaml -p "$$project" "$$@"; }; \
	trap 'compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT INT TERM; \
	compose up -d --wait postgres rabbitmq; \
	port=$$(compose port postgres 5432 | awk -F: '{print $$NF}'); \
	rabbit_port=$$(compose port rabbitmq 5672 | awk -F: '{print $$NF}'); \
	test -n "$$port" || { echo "postgres test port not found" >&2; exit 1; }; \
	test -n "$$rabbit_port" || { echo "rabbitmq test port not found" >&2; exit 1; }; \
	GOWORK=off \
	FRAMEWORK_TEST_STARTER=1 \
	FRAMEWORK_REQUIRE_POSTGRES=1 \
	FRAMEWORK_REQUIRE_RABBIT=1 \
	FRAMEWORK_TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$$port/postgres?sslmode=disable" \
	FRAMEWORK_TEST_RABBIT_URL="amqp://framework:framework@127.0.0.1:$$rabbit_port/" \
	go test -race -count=1 ./internal/scaffold

test-compose: prepare-test-modules
	@set -eu; \
	GOWORK=off FRAMEWORK_TEST_COMPOSE=1 go test -race -count=1 ./internal/scaffold -run TestGeneratedComposeStack

test-ops: prepare-test-modules
	@set -eu; \
	GOWORK=off FRAMEWORK_TEST_OPS=1 go test -race -count=1 ./internal/scaffold -run TestGeneratedOpsDashboards
