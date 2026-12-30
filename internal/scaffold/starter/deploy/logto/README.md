# Optional Logto issuer

Deploy this directory as a separate Coolify Docker Compose resource when the
project needs its own identity store. Keep its Postgres volume independent from
the application database.

| Variable | Value |
| --- | --- |
| `LOGTO_ENDPOINT` | Public issuer origin without a trailing slash or `/oidc`, for example `https://auth.example.com` |
| `LOGTO_DB_PASSWORD` | Unique random alphanumeric database password |

Route only the `logto` service's issuer listener publicly (container port
3001). Keep its database and admin console private. Wait for Postgres to become
healthy, the migration job to exit successfully and Logto to pass its health
check. Confirm `https://auth.example.com/oidc/.well-known/openid-configuration`
returns the matching issuer and supports S256 PKCE.

Redeploying the Go application must never restart this issuer stack.
