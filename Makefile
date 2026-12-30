SHELL := /bin/sh
export GOTOOLCHAIN := go1.26.12
TEST_COMPOSE := docker compose -f compose.test.yaml -p framework-test
GENERATED_API := internal/scaffold/starter/internal/users/internal/ingress/api/api.gen.go

.PHONY: check check-generated generate test-postgres

check:
	go build ./...
	go tool golangci-lint run ./...
	go tool golangci-lint fmt --diff ./...
	$(MAKE) check-generated
	go test -race ./...

generate:
	go generate ./...

check-generated:
	@tmp=$$(mktemp); \
	trap 'rm -f "$$tmp"' EXIT INT TERM; \
	cp "$(GENERATED_API)" "$$tmp"; \
	go generate ./...; \
	cmp -s "$(GENERATED_API)" "$$tmp" || { \
		echo "OpenAPI bindings are stale; run make generate" >&2; \
		exit 1; \
	}

test-postgres:
	@set -eu; \
	trap '$(TEST_COMPOSE) down -v --remove-orphans >/dev/null 2>&1 || true' EXIT INT TERM; \
	$(TEST_COMPOSE) up -d --wait postgres; \
	port=$$($(TEST_COMPOSE) port postgres 5432 | awk -F: '{print $$NF}'); \
	test -n "$$port" || { echo "postgres test port not found" >&2; exit 1; }; \
	FRAMEWORK_REQUIRE_POSTGRES=1 \
	FRAMEWORK_TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$$port/postgres?sslmode=disable" \
	go test -race -count=1 ./...
