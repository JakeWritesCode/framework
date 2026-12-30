# Authentication

The [first migration](../internal/scaffold/starter/internal/db/migrations/00001_users.sql)
creates profiles and identity bindings, and
[the second](../internal/scaffold/starter/internal/db/migrations/00002_sessions.sql)
creates the SCS session table. The starter implements the browser, API and MCP
flows below. Generate the starter with `go tool framework init --with users`; additional scaffolding commands are future work. You can deploy the Logto service independently. For a local serve/login
walkthrough, see the [quickstart](../README.md#run-the-starter).

1. [Deploy Logto on Coolify](auth/logto.md) or use an existing issuer.
2. [Register a browser, API and MCP client](auth/clients.md).
3. [Verify sign-in, token refresh and account lifecycle](auth/testing.md).

## Who owns what?

| Component | Responsibility |
| --- | --- |
| [Logto](decisions/0002-logto.md) | Sign-up, credentials, recovery, MFA, consent, signing keys and token issuance |
| `identity` | Browser sessions, bearer verification and the authenticated caller |
| `users` | Local profile, onboarding, account status and business permissions |

## Browser sessions

Use [go-oidc](https://pkg.go.dev/github.com/coreos/go-oidc/v3/oidc) and
[oauth2](https://pkg.go.dev/golang.org/x/oauth2) for discovery and the code flow
with S256 PKCE. Bind short-lived, single-use state and nonce to the initiating
browser. Verify the issuer, ID token audience, expiry and nonce. Keep return
paths on the app's host.

Use [SCS](https://pkg.go.dev/github.com/alexedwards/scs/v2) with
[pgxstore](https://pkg.go.dev/github.com/alexedwards/scs/pgxstore) on the app
pool. Add its table through Goose and let the host schedule expiry cleanup.
Renew the session token on login and privilege changes.

Send an opaque cookie with `Secure`, `HttpOnly` and `SameSite=Lax`. Apply
[CSRF protection](https://pkg.go.dev/net/http#CrossOriginProtection) to
cookie-authenticated writes, including logout. Destroy the local session
before signing out of Logto.

## API and MCP requests

Keep session middleware off bearer-only routes. Verify access tokens with
[jwx](https://pkg.go.dev/github.com/lestrrat-go/jwx/v3/jwt#WithKeySet) using
the configured issuer's keys and allowed algorithms.

- Require distinct, non-empty API and MCP audiences at startup.
- Check signature, issuer, audience, expiry, subject, approved client and scopes.
- Reject ID tokens, raw personal tokens and requests mixing cookies and bearer
  credentials. Keep machine clients out of user-only operations.
- Use the [MCP Go SDK](https://github.com/modelcontextprotocol/go-sdk/blob/main/docs/protocol.md)
  for resource metadata, bearer challenges and tool handling.

## Local accounts

Browser onboarding creates a profile under the project's sign-up policy.
Look up the user by `(issuer, subject)`. Email is mutable. API requests and
tool calls can only use existing accounts. Check the local account and client
on every request, then enforce business permissions in the domain.

Store the local user ID and session version in each browser session. Compare
the version with the active binding on every request.

When disabling an account, block its binding and increment the session version
in one transaction. Deleting an account removes the local profile, blocks its
binding, increments the session version and records `users.deleted.v1` in the
outbox in one transaction. Keep the blocked binding to prevent automatic
re-enrolment. Other projects can continue using the same Logto identity.

[Provider-side revocation](https://docs.logto.io/end-user-flows/sign-out)
can take until token expiry to reach an offline verifier. Local account
checks let a project block access immediately.
