# ADR 0001 · Use pgx and numbered Goose migrations

**Accepted · 2026-12-30**

## Context

Apps in a project share a Postgres database. Deployments can overlap and
integration tests need to exercise the same schema changes as production.

## Decision

The host owns a [pgx pool](../../postgres/pool.go). Apps use parameterised
SQL and explicit transactions. Keep one sequence of numbered, embedded
[SQL migrations](../../internal/scaffold/starter/internal/db/migrations/)
per project. Run them with `server migrate` under a
[Goose session lock](../../postgres/migrate.go).

## Consequences

The deploy process must finish migration before serving traffic. New
migrations take the next available version above the highest existing one.
Applied versions stay fixed. [Integration tests](../../internal/scaffold/starter/cmd/server/main_test.go)
cover concurrent runs, repeat runs and failure recovery.
