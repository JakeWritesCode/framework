# framework

A Go starter for building apps that share a Postgres database. The bundled
`users` app includes migrations, OIDC browser sign-in, signed API and MCP
access-token verification, profile read/update/delete endpoints, a
transactional outbox, optional RabbitMQ delivery through an opt-in `progress`
subscriber and host telemetry. Generate or extend projects with
`go tool framework init --with users`, `add users` and `startapp <name>`.

## Generate a project

These commands run from the root of a new Go module. `v0.1.0` is the planned
published version and is not published yet; until then use a local candidate
tool (the repository's `make test-starter` demonstrates installing one from a
temporary module proxy) or replace the version with the published release.

```sh
go mod init example.com/garden
go get -tool example.com/you/framework/cmd/framework@v0.1.0
go tool framework init --with users
```

`init` checks for conflicts before writing, rewrites project imports while
keeping `example.com/you/framework` imports, pins the OpenAPI generator and
runs `go mod tidy`. In an existing module with numbered migrations, use
`go tool framework add users` instead: it allocates the next migration numbers,
leaves hand-written host files and existing data untouched, and prints the host
wiring to apply. Use `go tool framework startapp invoices` to scaffold an
editable blank app for another domain with its own empty OpenAPI contract,
events package and next migration; it prints the host wiring and exposes no
operations until defined.

## Run the generated project

Run these commands from the generated project module root.

```sh
cp .env.example .env
```

`.env` is ignored by the generated `.gitignore`; keep `.env.example` tracked.
Register **three separate clients** in Logto as described in
[Register project clients](docs/auth/clients.md): a browser client, a direct API
client and an MCP client. Then edit `.env` with:

- `AUTH_ISSUER` and `MCP_ISSUER` set to the same issuer
- `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET` from the browser client
- `API_AUDIENCE` and `API_ALLOWED_CLIENTS` from the API resource/client
- `MCP_RESOURCE` and `MCP_ALLOWED_CLIENTS` from the MCP resource/client
- `AUTH_REDIRECT_URL=http://127.0.0.1:8080/auth/callback` and
  `AUTH_LOGOUT_REDIRECT_URL=http://127.0.0.1:8080/` matching Logto exactly

Keep the local example explicit: `AUTH_COOKIE_SECURE=false` is accepted only
when the callback is plain HTTP on a loopback host. Use HTTPS and
`AUTH_COOKIE_SECURE=true` anywhere else.

Run the whole stack from the shipped multi-stage `Dockerfile` and
`compose.yaml`:

```sh
docker compose up -d --build --wait
```

One immutable image runs `migrate`, `api` and `worker`. The one-off migration
job must succeed before both long-running services start; Postgres data stays
in a named volume. The RabbitMQ service pins the stable hostname `rabbitmq` so
its node identity and durable volume survive container replacement. If you
upgrade an existing deployment that used an earlier Compose file, export the
broker definitions or back up the old node data before switching; changing the
node name starts RabbitMQ with a fresh mnesia directory on the same volume. Only the API publishes a loopback HTTP port; the worker,
admin metrics (`:9090` and `:9091`) and database ports stay private. For Go
development instead, run against the bundled Postgres:

```sh
docker compose up -d --wait postgres
set -a; . ./.env; set +a
go run ./cmd/server migrate
# In two terminals with the same .env loaded:
go run ./cmd/server serve
go run ./cmd/server worker
```

The API process (`serve`) owns HTTP, MCP, the outbox relay and session cleanup.
The worker process (`worker`) owns RabbitMQ consumers, jobs and its own private
health/metrics listener; it stays healthy and idle with Rabbit disabled and
needs no browser or OIDC settings. Both share only the database and use
separate pools and log roles.

The migration command runs `migrations.Up`; `/readyz` runs `migrations.Ready`
with requirements derived when the project was generated. Then open the
browser login path with an explicit local return URL:

```text
http://127.0.0.1:8080/auth/login?return=/v1/users/me
```

Plain `http://127.0.0.1:8080/auth/login` lands on `/` after sign-in. `/healthz`
checks the process and `/readyz` requires the migrated schema. Account deletion
writes `users.deleted.v1` to the outbox: `OUTBOX_MODE=pending` is the example
default, while `OUTBOX_MODE=local_only` records bounded local-only rows. The
host schedules an outbox relay pass; pending rows wait until a publisher is
configured, while queue depth, oldest pending age and failures are reported.
Stop either process with SIGTERM or Ctrl-C so in-flight work drains;
`docker compose down` stops Postgres without deleting its volume.

### Optional RabbitMQ delivery

Start the optional broker profile and enable the Rabbit settings in `.env`
(`RABBIT_URL` uses `127.0.0.1` for host Go runs; Compose containers use
`COMPOSE_RABBIT_URL=amqp://framework:framework@rabbitmq:5672/`):

```sh
docker compose --profile rabbit up -d --wait
```

For host Go runs against only the broker:

```sh
docker compose --profile rabbit up -d --wait postgres rabbitmq
# With .env loaded and the host RABBIT_URL uncommented:
go run ./cmd/server worker
# In another shell with the same .env loaded:
go run ./cmd/server serve
```

The worker registers the single `progress.users.deleted` subscription and
exposes private health, readiness and metrics at
`http://127.0.0.1:9091` by default (`WORKER_ADMIN_ADDR` overrides it). The
Rabbit example settings use `amqp://framework:framework@127.0.0.1:5672/` and
`RABBIT_EXPECTED_BINDINGS=progress.users.deleted:users.deleted.v1` so the
publisher verifies and establishes the required queue binding. Without
`RABBIT_URL`, the default starter stays broker-free and the worker stays idle.

## Run the checked-in starter

Checkout-only steps for contributors (not needed in a generated project):

```sh
cd internal/scaffold/starter
docker compose up -d --wait postgres
cp .env.example .env
```

The `.env` and server commands above apply unchanged from that directory.

## Run the checks

From the repository root, `make check` builds, lints and runs the fast Go
suite without Docker. `make test-postgres` runs the full suite against a
disposable Postgres database. Authentication flows are verified against the
local test issuer in `make test-postgres`. `make test-rabbit` adds a
disposable RabbitMQ service for confirms, returns, retries, dead-lettering and
end-to-end progress delivery. `make test-compose` builds a generated project
with vendored dependencies and exercises its Compose stack end to end against
a disposable local issuer and database. `make test-ops` validates the generated
`ops/` dashboards, provisioning, Alloy and Prometheus configuration against
disposable monitoring telemetry.

## Documentation

- [Authentication](docs/auth.md)
- [Add a field to a generated app](docs/guides/adding-a-field.md)
- [Add background work to an app](docs/guides/background-jobs.md)
- [Deploy Logto on Coolify](docs/auth/logto.md)
- [Architecture decisions](docs/decisions/README.md)
- [Split API and worker processes](docs/decisions/0004-api-worker-split.md)
