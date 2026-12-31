# Monitoring configuration

The application exposes Prometheus metrics on private listeners and writes
structured JSON logs to stdout. Keep Grafana, Prometheus, Loki and Alloy
outside the application Compose project.

- `prometheus/scrape.yml` scrapes `api:9090` and `worker:9091` separately and
  adds the indexed `service`, `environment` and `role` labels. Mount it as the
  external Prometheus configuration and keep the labels in sync with
  `SERVICE_NAME`, `ENVIRONMENT` and the Compose services.
- `alloy/config.alloy` tails only Docker containers that opt in with the
  `framework.logs=true` label, using `framework.role` (`api` or `worker`),
  `framework.service` and `framework.environment` labels set by
  `compose.yaml`. Only `service`, `environment`, `role` and `app` become
  indexed labels; request, correlation, job and event IDs stay in the JSON
  body. Compose services default to JSON logs; native Go development keeps
  text logs unless `LOG_FORMAT=json` is set. Mount `/var/run/docker.sock`
  read-only and point `loki.write` at your Loki endpoint.
- `grafana/provisioning/dashboards/dashboards.yaml` provisions every JSON file
  in `grafana/dashboards/`. Mount that directory at
  `/var/lib/grafana/dashboards`.
- The dashboards select existing Prometheus and Loki data sources through
  datasource variables, so their UIDs are configurable without editing the
  dashboard JSON. `grafana/provisioning/datasources/datasources.yaml` is an
  optional provider with configurable UID and URL environment variables:
  `PROMETHEUS_DATASOURCE_UID`, `PROMETHEUS_URL`, `LOKI_DATASOURCE_UID` and
  `LOKI_URL`.

The API dashboard covers request rate, p95 latency, 5xx responses, MCP
failures, pool waits and process resources. The background dashboard covers
worker health and pool waits, River queue depth, oldest ready age, duration,
retries and failures, outbox lag and relay publishes on the `api` role, plus
clearly marked optional RabbitMQ publish/consume panels. Both include Loki log
panels filtered by the `correlation_id` variable to follow one request across
roles or filter to the worker role alone.

Broker-free deployments keep all non-Rabbit panels populated; the optional
RabbitMQ panels simply show no data.


## Coolify Docker Compose deployments

Coolify escapes `$` inside Compose service labels by default, which leaves
`framework.service` and `framework.environment` as literal
`${SERVICE_NAME:-garden}` and `${ENVIRONMENT:-development}` placeholders.
Disable "Escape special characters in labels" for the application in Coolify
(`is_container_label_escape_enabled: false` through the API) so Docker Compose
interpolates those labels from the environment. Otherwise Alloy ships logs and
remote-written metrics with the wrong `service` and `environment` labels.
