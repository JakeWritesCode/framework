# ADR 0002 · Run Logto OSS separately from the Go app

**Accepted · 2026-12-30**

## Context

The browser, scripts and remote MCP clients need one account. Projects run
on self-hosted Coolify and need login, recovery, MFA and OAuth without a
hosted identity subscription.

## Decision

Run [Logto OSS](https://github.com/logto-io/logto) as a separate Compose
project with its own Postgres volume. Start with
[1.47.0](https://github.com/logto-io/logto/releases/tag/v1.47.0), the version
used for the [ChatGPT refresh test](0003-chatgpt-refresh.md).

Logto owns credentials and grants. The Go app owns the local profile,
permissions and sessions. Link accounts by issuer and subject.

## Alternatives considered

- [Authelia's Go provider](https://github.com/authelia/oauth2-provider)
  leaves login, consent and storage to the project.
- [TheAuth Go](https://github.com/glincker/theauth-go) marked its Postgres
  storage as beta at evaluation time.
- [Keycloak](https://www.keycloak.org/securing-apps/mcp-authz-server)
  listed the resource indicators needed for MCP as experimental.

## Consequences

App deployments leave sign-in available. Operators maintain a second service,
back it up separately and configure email delivery. [Logto OSS](https://docs.logto.io/logto-oss)
retains Logto branding and has one application tenant per installation.

Share an issuer only across projects that intentionally share an account
directory and registration policy. Keep public sign-up separate from a
private sign-in-only directory. Deleting a local profile leaves the shared
identity intact.

[Set up the issuer](../auth/logto.md) · [Account lifecycle](../auth.md#local-accounts)
