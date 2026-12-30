# framework

A Go starter for building apps that share a Postgres database. The first app is
`users`. You can run its migrations today. The server and scaffolding CLI are
still in development.

## Run the first migration

Start in the repository root with Go 1.26.12 and Docker Compose installed.

```sh
cd internal/scaffold/starter
docker compose up -d --wait postgres
DATABASE_URL="postgres://garden:garden@127.0.0.1:${POSTGRES_PORT:-5432}/garden?sslmode=disable" \
  go run ./cmd/server migrate
docker compose exec -T postgres psql -U garden -d garden -c '\dt'
```

Look for `profiles`, `identity_bindings` and `goose_db_version`. You can run
the migration again safely. Use `docker compose down` in the same directory
to stop Postgres and keep your data.

## Run the checks

From the repository root, `make check` builds, lints and runs the Go tests.
`make test-postgres` runs the migration tests in a disposable database.

## Documentation

- [Authentication](docs/auth.md)
- [Deploy Logto on Coolify](docs/auth/logto.md)
- [Architecture decisions](docs/decisions/README.md)
