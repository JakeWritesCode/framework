SHELL := /bin/sh
export GOTOOLCHAIN := go{{GO_VERSION}}

.PHONY: check check-ci check-generated generate test-postgres test-rabbit test-compose

check:
	go build ./...
	go tool golangci-lint run ./...
	go tool golangci-lint fmt --diff ./...
	$(MAKE) check-generated
	go test -race ./...

check-ci:
	go tool actionlint -no-color .github/workflows/ci.yml

generate:
	go generate ./...

check-generated:
	@set -eu; \
	tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT INT TERM; \
	find . -name api.gen.go -not -path './vendor/*' | sort > "$$tmp/files"; \
	while IFS= read -r file; do mkdir -p "$$tmp/$$(dirname "$$file")"; cp "$$file" "$$tmp/$$file"; done < "$$tmp/files"; \
	if ! go generate ./...; then \
		echo "OpenAPI generation failed" >&2; \
		exit 1; \
	fi; \
	find . -name api.gen.go -not -path './vendor/*' | sort > "$$tmp/files.after"; \
	if ! cmp -s "$$tmp/files" "$$tmp/files.after"; then \
		echo "OpenAPI generated file list changed; run make generate" >&2; \
		exit 1; \
	fi; \
	failed=0; \
	while IFS= read -r file; do \
		if ! cmp -s "$$file" "$$tmp/$$file"; then \
			echo "OpenAPI bindings are stale: $$file; run make generate" >&2; \
			cp "$$tmp/$$file" "$$file"; \
			failed=1; \
		fi; \
	done < "$$tmp/files"; \
	exit $$failed

test-postgres:
	@set -eu; \
	project="app-test-$$(date +%s)-$$$$"; \
	compose() { docker compose -f compose.test.yaml -p "$$project" "$$@"; }; \
	trap 'compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT INT TERM; \
	compose up -d --wait postgres; \
	port=$$(compose port postgres 5432 | awk -F: '{print $$NF}'); \
	test -n "$$port" || { echo "postgres test port not found" >&2; exit 1; }; \
	FRAMEWORK_REQUIRE_POSTGRES=1 \
	FRAMEWORK_TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$$port/postgres?sslmode=disable" \
	go test -race -count=1 ./...

test-rabbit:
	@set -eu; \
	project="app-test-$$(date +%s)-$$$$"; \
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

test-compose:
	@set -eu; \
	stage=$$(mktemp -d); \
	trap 'rm -rf "$$stage"' EXIT INT TERM; \
	tar -cf - --exclude=.git --exclude=.env --exclude=vendor . | (cd "$$stage" && tar -xf -); \
	cd "$$stage"; \
	go mod vendor; \
	FRAMEWORK_TEST_COMPOSE=1 go test -count=1 -run TestComposeStackSmoke ./cmd/server
