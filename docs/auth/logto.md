# Deploy Logto on Coolify

Already have a suitable issuer? [Register new clients for the project](clients.md).
Share an issuer only when projects share a directory and sign-up policy.

## 1. Create the service

Create a separate [Coolify Docker Compose application](https://coolify.io/docs/applications/builds/docker-compose)
using [deploy/logto/compose.yaml](../../deploy/logto/compose.yaml).
Keep its Postgres volume independent of the Go app.

| Coolify variable | Value |
| --- | --- |
| `LOGTO_ENDPOINT` | Public origin such as `https://auth.example.com`, without a trailing slash or `/oidc` |
| `LOGTO_DB_PASSWORD` | A unique random alphanumeric secret. Compose inserts it into the database URL. |

## 2. Route the issuer

Set the domain for the `logto` service to `https://auth.example.com:3001`.
Coolify uses the suffix to select the internal port. Clients use the public
HTTPS origin without the port. Trust forwarded headers only from the proxy.

Keep the database and admin console private. For initial setup, tunnel local
port 3002 to port 3002 on the container's private IP, then open
`http://localhost:3002`. Choose the registration policy and configure an
email connector for verification and recovery.

## 3. Check discovery

Wait for [Postgres 18](https://hub.docker.com/_/postgres) to become healthy,
the migration job to exit successfully and Logto to pass its health check.

```sh
curl -fsS https://auth.example.com/oidc/.well-known/openid-configuration
```

Expect `issuer` to equal `https://auth.example.com/oidc` and
`code_challenge_methods_supported` to include `S256`. Use that public issuer
in the app. The app needs no Logto database credentials or Management API key.

## Upgrades

Back up the provider database separately. Update both Logto image pins
together. Only the provider deployment runs the [seed and alteration job](https://docs.logto.io/logto-oss/using-cli).
See [Logto's deployment guide](https://docs.logto.io/logto-oss/deployment-and-configuration)
for proxy and database settings.

Next, [register the project clients](clients.md).
