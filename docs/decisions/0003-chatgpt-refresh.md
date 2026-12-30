# ADR 0003 · Register ChatGPT as a public web client

**Accepted · 2026-12-30**

## Context

In Interweb's 26 December 2026 test, a native registration completed login
but ChatGPT omitted `offline_access` and `prompt=consent`. Logto issued no
refresh token. The user had to sign in again after five minutes.

## Decision

Use a dedicated third-party SPA registration with S256 PKCE, no client
secret and refresh rotation. When the connector omits the offline request,
enable `alwaysIssueRefreshToken` only for this registration. Logto applied
that setting to web clients in the tested release.

## Consequences

Interweb successfully called a tool after about 310 seconds idle with a
300-second access token. Logto recorded a refresh with rotation and no
further interactive authorisation.

The [refresh token remains bound to the Logto session](https://docs.logto.io/integrate-logto/application-data-structure).
Each new deployment still needs its own [idle-expiry test](../auth/testing.md#live-chatgpt-refresh).

[Configure the ChatGPT client](../auth/clients.md#chatgpt-and-mcp)
