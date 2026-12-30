# ADR 0004 · Keep one API process and one worker process

**Accepted · 2026-12-30**

## Context

Every project uses the same Postgres database and may have no background work
at all. HTTP and MCP traffic must stay available while background delivery
restarts, and browser credentials must not be required by processes that only
run jobs or consume events. Deploying a separate binary per app would multiply
containers and connection pools.

## Decision

One image runs two always-started long-lived commands plus a migration command:

- `server serve` is the API: HTTP, MCP, outbox relay, session cleanup and
  enqueueing. It never executes River jobs or consumes Rabbit subscriptions.
- `server worker` is the background process: Rabbit consumers and, from G16,
  River execution and schedules. It exposes only a private admin listener for
  health, readiness and metrics and needs no OIDC browser settings.
- `server migrate` applies the Goose sequence once and exits.

Each process owns its own logger role (`api`, `worker`, `migrate`), Postgres
pool and connection limit, metrics registry and bounded shutdown budget. Apps
register their typed handlers with the host through `RegisterListeners` or
`RegisterJobs`; the host owns connection lifetimes and reconnects. An idle
worker with no handlers stays healthy.

## Consequences

Both services must be deployed together, but either can restart independently.
Operators scrape API and worker metrics separately and correlate their logs by
service and `correlation_id`. RabbitMQ remains optional: without a broker URL
the worker stays idle and the API keeps recording outbox events.

[Run the two processes](../../README.md#run-the-generated-project)
