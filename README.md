# framework

A Go starter for building apps that share a Postgres database. The bundled
`users` app includes migrations, OIDC browser sign-in, signed API and MCP
access-token verification, profile read/update/delete endpoints, a
transactional outbox, optional RabbitMQ delivery through an opt-in `progress`
subscriber and host telemetry. Generate it with `go tool framework init
--with users`; `add` and `startapp` scaffolding commands are future work.

## Generate a project

Install the pinned tool in a new Go module, then generate the editable starter:

```sh
go mod init example.com/garden
go get -tool example.com/you/framework/cmd/framework@v0.1.0
go tool framework init --with users
```

`init` checks for conflicts before writing, rewrites project imports while
keeping `example.com/you/framework` imports, pins the OpenAPI generator and
runs `go mod tidy`. In an existing module, `go tool framework add users`
installs the app with the next available migration numbers, leaves
hand-written host files untouched and prints the host wiring to apply. Use
`go tool framework startapp invoices` to scaffold an editable blank app for
another domain with its own empty OpenAPI contract, events package and next
migration; it prints the host wiring and exposes no operations until defined. `make test-starter` builds an unpublished candidate into a
temporary local module proxy and verifies generation, migration, HTTP/MCP
tests and OpenAPI regeneration outside this repository.

## Run the starter

Use Go 1.26.12, Docker Compose and a Logto OSS issuer (or an existing OIDC
issuer). See [Deploy Logto on Coolify](docs/auth/logto.md), or run it locally
for development.

```sh
cd internal/scaffold/starter
docker compose up -d --wait postgres
cp .env.example .env
```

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

```sh
set -a; . ./.env; set +a
go run ./cmd/server migrate
go run ./cmd/server serve
```

Then open the browser login path with an explicit local return URL:

```text
http://127.0.0.1:8080/auth/login?return=/v1/users/me
```

Plain `http://127.0.0.1:8080/auth/login` lands on `/` after sign-in. `/healthz`
checks the process and `/readyz` requires the migrated schema. Account deletion
writes `users.deleted.v1` to the outbox: `OUTBOX_MODE=pending` is the example
default, while `OUTBOX_MODE=local_only` records bounded local-only rows. The
host schedules an outbox relay pass; pending rows wait until a publisher is
configured, while queue depth, oldest pending age and failures are reported.
Set `RABBIT_URL` and optionally `RABBIT_EXCHANGE` to publish pending events
through RabbitMQ; run the example subscriber with `go run ./cmd/progress`.
Without `RABBIT_URL`, the default starter stays broker-free. Stop `serve`
with SIGTERM or Ctrl-C so in-flight requests drain; `docker compose down`
stops Postgres without deleting its volume.

## Run the checks

From the repository root, `make check` builds, lints and runs the fast Go
suite without Docker. `make test-postgres` runs the full suite against a
disposable Postgres database. Authentication flows are verified against the
local test issuer in `make test-postgres`. `make test-rabbit` adds a
disposable RabbitMQ service for confirms, returns, retries, dead-lettering and
end-to-end progress delivery.

## Documentation

- [Authentication](docs/auth.md)
- [Add a field to a generated app](docs/guides/adding-a-field.md)
- [Deploy Logto on Coolify](docs/auth/logto.md)
- [Architecture decisions](docs/decisions/README.md)
