package scaffold

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v3"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/identity/authtest"
)

type opsDashboard struct {
	UID        string `json:"uid"`
	Title      string `json:"title"`
	Panels     []opsPanel
	Templating struct {
		List []map[string]any `json:"list"`
	} `json:"templating"`
}

type opsPanel struct {
	ID         int            `json:"id"`
	Title      string         `json:"title"`
	Type       string         `json:"type"`
	Datasource map[string]any `json:"datasource"`
	Targets    []struct {
		Expr       string         `json:"expr"`
		Datasource map[string]any `json:"datasource"`
	} `json:"targets"`
}

type opsQueryResult struct {
	Metric map[string]string `json:"metric"`
	Value  []any             `json:"value"`
}

type opsLokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

func TestGeneratedOpsDashboards(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_OPS") != "1" {
		t.Skip("FRAMEWORK_TEST_OPS is not set; run make test-ops")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "compose", "version").CombinedOutput(); err != nil {
		t.Fatalf("docker compose is required: %v\n%s", err, out)
	}

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	proxyDir := t.TempDir()
	candidateVersion := "v0.1.0-test." + randomSuffix(t)
	writeCandidateProxy(t, repoRoot, proxyDir, candidateVersion)
	modCacheOut, err := exec.CommandContext(ctx, "go", "env", "GOMODCACHE").CombinedOutput()
	if err != nil {
		t.Fatalf("go env GOMODCACHE: %v: %s", err, modCacheOut)
	}
	modCache := strings.TrimSpace(string(modCacheOut))
	cacheProxy := filepath.Join(modCache, "cache", "download")
	proxyChain := "file://" + filepath.ToSlash(proxyDir) +
		",file://" + filepath.ToSlash(cacheProxy) + ",off"
	baseEnv := commandEnv(map[string]string{
		"GOWORK":    "off",
		"GOPROXY":   proxyChain,
		"GOSUMDB":   "off",
		"GOFLAGS":   "",
		"GONOSUMDB": "*",
	})
	projectDir, err := os.MkdirTemp("", "framework-ops-project-")
	if err != nil {
		t.Fatalf("create ops project directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(projectDir) })
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "init", "example.com/garden")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "get", "-tool", FrameworkModule+"/cmd/framework@"+candidateVersion)
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "init", "--with", "users")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "vendor")

	dashboards := validateGeneratedOps(t, ctx, projectDir)
	apiDashboard := dashboards["api"]
	backgroundDashboard := dashboards["background"]

	provider := authtest.NewPublic("ops-web", "ops-web-secret")
	t.Cleanup(provider.Close)
	issuerTLS := startPublicIssuerTLSProxy(t, provider)
	t.Cleanup(issuerTLS.Close)
	provider.SetPublicBaseURL(fmt.Sprintf("https://host.docker.internal:%d", issuerTLS.Port()))
	if err := os.WriteFile(filepath.Join(projectDir, "test-ca.pem"), issuerTLS.CAPEM(), 0o644); err != nil {
		t.Fatalf("write ops test CA: %v", err)
	}
	lokiTestConfig := `auth_enabled: false
server:
  http_listen_port: 3100
  grpc_listen_port: 9096
common:
  path_prefix: /loki
  storage:
    filesystem:
      chunks_directory: /loki/chunks
      rules_directory: /loki/rules
  replication_factor: 1
  ring:
    kvstore:
      store: inmemory
schema_config:
  configs:
    - from: 2020-10-24
      store: tsdb
      object_store: filesystem
      schema: v13
      index:
        prefix: index_
        period: 24h
limits_config:
  allow_structured_metadata: true
  discover_service_name: []
  discover_log_levels: false
`
	if err := os.WriteFile(filepath.Join(projectDir, "loki.test.yaml"), []byte(lokiTestConfig), 0o644); err != nil {
		t.Fatalf("write Lokit test config: %v", err)
	}

	apiPort := addrPort(t, freeLoopbackAddr(t))
	pgPort := addrPort(t, freeLoopbackAddr(t))
	rabbitPort := addrPort(t, freeLoopbackAddr(t))
	prometheusPort := addrPort(t, freeLoopbackAddr(t))
	lokiPort := addrPort(t, freeLoopbackAddr(t))
	suffix := randomSuffix(t)
	projectName := "framework-ops-" + suffix
	imageTag := "framework-ops-" + suffix + ":local"
	apiAudience := "https://api.ops.test/v1"

	override := fmt.Sprintf(`services:
  api:
    extra_hosts:
      - "host.docker.internal:host-gateway"
    volumes:
      - ./test-ca.pem:/etc/ssl/test-ca.pem:ro
    environment:
      SSL_CERT_FILE: /etc/ssl/test-ca.pem
  worker:
    extra_hosts:
      - "host.docker.internal:host-gateway"
  prometheus:
    image: prom/prometheus:v3.17.0
    command:
      - --config.file=/etc/prometheus/prometheus.yml
      - --storage.tsdb.path=/prometheus
    volumes:
      - ./ops/prometheus/scrape.yml:/etc/prometheus/prometheus.yml:ro
    ports:
      - "127.0.0.1:%s:9090"
    depends_on:
      api:
        condition: service_started
      worker:
        condition: service_started
  loki:
    image: grafana/loki:3.5.1
    command: ["-config.file=/etc/loki/config.yaml"]
    volumes:
      - ./loki.test.yaml:/etc/loki/config.yaml:ro
    ports:
      - "127.0.0.1:%s:3100"
  alloy:
    image: grafana/alloy:v1.9.2
    command:
      - run
      - --server.http.listen-addr=0.0.0.0:12345
      - --storage.path=/tmp/alloy
      - /etc/alloy/config.alloy
    volumes:
      - ./ops/alloy/config.alloy:/etc/alloy/config.alloy:ro
      - /var/run/docker.sock:/var/run/docker.sock:ro
    depends_on:
      loki:
        condition: service_started
`, prometheusPort, lokiPort)
	if err := os.WriteFile(filepath.Join(projectDir, "compose.test.yaml"), []byte(override), 0o644); err != nil {
		t.Fatalf("write ops compose override: %v", err)
	}
	stack := &composeStack{
		t:       t,
		dir:     projectDir,
		project: projectName,
		baseArgs: []string{
			"-f", "compose.yaml",
			"-f", "compose.test.yaml",
			"--env-file", ".env",
		},
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()
		_, _ = stack.run(cleanupCtx, "--profile", "rabbit", "down", "-v", "--remove-orphans")
	})
	writeEnv := func(rabbitURL string) {
		t.Helper()
		lines := []string{
			"POSTGRES_USER=garden",
			"POSTGRES_PASSWORD=garden",
			"POSTGRES_DB=garden",
			"POSTGRES_PORT=" + pgPort,
			"RABBIT_PORT=" + rabbitPort,
			"API_PORT=" + apiPort,
			"APP_IMAGE=" + imageTag,
			"DATABASE_URL=postgres://garden:garden@127.0.0.1:" + pgPort + "/garden?sslmode=disable",
			"API_AUDIENCE=" + apiAudience,
			"API_ALLOWED_CLIENTS=ops-api-client",
			"MCP_ISSUER=" + provider.Issuer,
			"MCP_RESOURCE=http://127.0.0.1:" + apiPort + "/mcp",
			"MCP_ALLOWED_CLIENTS=ops-mcp-client",
			"AUTH_ISSUER=" + provider.Issuer,
			"AUTH_CLIENT_ID=ops-web",
			"AUTH_CLIENT_SECRET=ops-web-secret",
			"AUTH_REDIRECT_URL=http://127.0.0.1:" + apiPort + "/auth/callback",
			"AUTH_LOGOUT_REDIRECT_URL=http://127.0.0.1:" + apiPort + "/",
			"AUTH_COOKIE_SECURE=false",
			"AUTH_HTTP_TIMEOUT=5s",
			"SHUTDOWN_TIMEOUT=5s",
			"SHUTDOWN_GRACE_PERIOD=10s",
			"SERVICE_NAME=garden",
			"APP_VERSION=ops-test",
			"ENVIRONMENT=development",
			"LOG_LEVEL=info",
			"LOG_FORMAT=json",
		}
		if rabbitURL != "" {
			lines = append(lines, "COMPOSE_RABBIT_URL="+rabbitURL)
		}
		if err := os.WriteFile(filepath.Join(projectDir, ".env"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatalf("write ops .env: %v", err)
		}
	}
	writeEnv("")

	cleanCtx, cleanCancel := context.WithTimeout(ctx, 5*time.Minute)
	if out, err := stack.run(cleanCtx, "up", "-d", "--build", "--wait"); err != nil {
		cleanCancel()
		t.Fatalf("ops compose up failed: %v\n%s\napi:\n%s\nworker:\n%s\nprometheus:\n%s\nalloy:\n%s",
			err, out, stack.bestEffortLogs("api"), stack.bestEffortLogs("worker"),
			stack.bestEffortLogs("prometheus"), stack.bestEffortLogs("alloy"))
	}
	cleanCancel()
	apiBase := "http://127.0.0.1:" + apiPort
	promBase := "http://127.0.0.1:" + prometheusPort
	lokiBase := "http://127.0.0.1:" + lokiPort
	waitHTTPStatus(t, "ops API ready", apiBase+"/readyz", http.StatusOK, 20*time.Second)
	waitHTTPStatus(t, "disposable Prometheus ready", promBase+"/-/ready", http.StatusOK, 30*time.Second)
	waitHTTPStatus(t, "disposable Loki ready", lokiBase+"/ready", http.StatusOK, 40*time.Second)

	conn, err := pgx.Connect(ctx, fmt.Sprintf(
		"postgres://garden:garden@127.0.0.1:%s/garden?sslmode=disable", pgPort,
	))
	if err != nil {
		t.Fatalf("connect ops Postgres from host: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	userA := "b0000000-0000-4000-8000-000000000001"
	userB := "b0000000-0000-4000-8000-000000000002"
	if _, err := conn.Exec(ctx,
		"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Ops Export'), ($2::uuid, 'Ops Delete')",
		userA, userB,
	); err != nil {
		t.Fatalf("seed ops profiles: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, 'ops-a', $2::uuid), ($1, 'ops-b', $3::uuid)",
		provider.Issuer, userA, userB,
	); err != nil {
		t.Fatalf("seed ops bindings: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 5)", userB,
	); err != nil {
		t.Fatalf("seed ops progress: %v", err)
	}
	for _, statement := range []string{
		"CREATE SEQUENCE ops_export_fail_seq",
		`CREATE FUNCTION ops_fail_first_export_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('ops_export_fail_seq') = 1 THEN
				RAISE EXCEPTION 'simulated export retry';
			END IF;
			RETURN NEW;
		END $$`,
		`CREATE TRIGGER ops_fail_first_export_update
		 BEFORE UPDATE ON user_exports FOR EACH ROW EXECUTE FUNCTION ops_fail_first_export_update()`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("create retry trigger: %v", err)
		}
	}
	tokenAWrite := provider.MintAccessToken(
		"ops-a", "ops-api-client", apiAudience,
		[]string{identity.APIScopeProfileWrite}, time.Now().Add(time.Hour),
	)
	tokenARead := provider.MintAccessToken(
		"ops-a", "ops-api-client", apiAudience,
		[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
	)
	tokenBWrite := provider.MintAccessToken(
		"ops-b", "ops-api-client", apiAudience,
		[]string{identity.APIScopeProfileWrite}, time.Now().Add(time.Hour),
	)
	client := &http.Client{Timeout: 5 * time.Second}
	request := func(method, path, token, requestID string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, apiBase+path, nil)
		if err != nil {
			t.Fatalf("build %s %s: %v", method, path, err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if requestID != "" {
			req.Header.Set("X-Request-ID", requestID)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read %s %s: %v", method, path, err)
		}
		return resp, body
	}

	readResp, readBody := request(http.MethodGet, "/v1/users/me", tokenARead, "ops-profile-read")
	if readResp.StatusCode != http.StatusOK {
		t.Fatalf("profile read status = %d: %s", readResp.StatusCode, readBody)
	}
	exportResp, exportBody := request(http.MethodPost, "/v1/users/me/exports", tokenAWrite, "ops-trace-1")
	if exportResp.StatusCode != http.StatusAccepted {
		t.Fatalf("ops export status = %d: %s", exportResp.StatusCode, exportBody)
	}
	var export struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(exportBody, &export); err != nil {
		t.Fatalf("decode ops export: %v", err)
	}
	waitForIntegration(t, "retried export ready", 40*time.Second, func() bool {
		resp, body := request(http.MethodGet, "/v1/users/me/exports/"+export.ID, tokenARead, "")
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var result struct {
			Status string `json:"status"`
		}
		return json.Unmarshal(body, &result) == nil && result.Status == "ready"
	})
	if !stack.workerReady(ctx) {
		t.Fatalf("worker was not ready:\n%s", stack.logs(ctx, "worker"))
	}

	// Broker-free view: non-broker panels populate and optional Rabbit panels
	// stay empty before the broker profile starts.
	waitPrometheusQuery(t, ctx, promBase,
		`framework_http_requests_total{service="garden", environment="development", role="api", route="/v1/users/me", status_class="2xx"}`,
		30*time.Second)
	waitPrometheusQuery(t, ctx, promBase,
		`framework_river_job_retries_total{service="garden", environment="development", role="worker", kind="users.export", queue="users"}`,
		30*time.Second)
	waitPrometheusQuery(t, ctx, promBase,
		`framework_river_job_attempts_total{service="garden", environment="development", role="worker", kind="users.export", outcome="error"}`,
		30*time.Second)
	// Generate another export after a baseline scrape so duration histograms
	// have an observed increase in a rate window.
	secondExportResp, secondExportBody := request(http.MethodPost, "/v1/users/me/exports", tokenAWrite, "ops-trace-2")
	if secondExportResp.StatusCode != http.StatusAccepted {
		t.Fatalf("second ops export status = %d: %s", secondExportResp.StatusCode, secondExportBody)
	}
	var secondExport struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(secondExportBody, &secondExport); err != nil {
		t.Fatalf("decode second ops export: %v", err)
	}
	waitForIntegration(t, "second export ready", 40*time.Second, func() bool {
		resp, body := request(http.MethodGet, "/v1/users/me/exports/"+secondExport.ID, tokenARead, "")
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var result struct {
			Status string `json:"status"`
		}
		return json.Unmarshal(body, &result) == nil && result.Status == "ready"
	})
	waitPrometheusQuery(t, ctx, promBase,
		`framework_river_job_duration_seconds_count{service="garden", environment="development", role="worker", kind="users.export"}`,
		30*time.Second)
	time.Sleep(6 * time.Second)
	if results, err := queryPrometheus(ctx, promBase,
		`framework_rabbit_publish_total{service="garden", environment="development"}`); err != nil {
		t.Fatalf("query broker-free Rabbit publish metric: %v", err)
	} else if len(results) != 0 {
		t.Fatalf("broker-free Rabbit publish metrics present: %+v", results)
	}
	if results, err := queryPrometheus(ctx, promBase,
		`framework_rabbit_consume_total{service="garden", environment="development"}`); err != nil {
		t.Fatalf("query broker-free Rabbit consume metric: %v", err)
	} else if len(results) != 0 {
		t.Fatalf("broker-free Rabbit consume metrics present: %+v", results)
	}
	// Alloy collected both containers into Loki, and only bounded labels are indexed.
	// Start an unrelated project's api container with a marker. Alloy must
	// only collect containers that opted in with the deployment labels.
	unrelatedName := "unrelated-api-" + suffix
	unrelatedCtx, unrelatedCancel := context.WithTimeout(ctx, 30*time.Second)
	if out, err := exec.CommandContext(unrelatedCtx, "docker", "run", "--rm", "-d",
		"--name", unrelatedName,
		"--label", "com.docker.compose.project=unrelated-project",
		"--label", "com.docker.compose.service=api",
		"alpine:3.22", "sh", "-c", "while true; do echo unrelated-collector-marker; sleep 1; done",
	).CombinedOutput(); err != nil {
		unrelatedCancel()
		t.Fatalf("start unrelated api container: %v\n%s", err, out)
	}
	unrelatedCancel()
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		_ = exec.CommandContext(cleanupCtx, "docker", "rm", "-f", unrelatedName).Run()
	})
	waitLokiQuery(t, ctx, lokiBase,
		`{service="garden", environment="development", role="worker"} | json | correlation_id="ops-trace-1"`,
		60*time.Second)
	if leaked := mustLokiQuery(t, ctx, lokiBase, `{service="garden"} |= "unrelated-collector-marker"`); len(leaked) != 0 {
		t.Fatalf("Alloy collected unrelated project logs: %+v", leaked)
	}
	alloyLogs := strings.ToLower(stack.logs(ctx, "alloy"))
	if strings.Contains(alloyLogs, "status=400") || strings.Contains(alloyLogs, "400 bad request") {
		t.Fatalf("Alloy reported rejected Loki batches:\n%s", stack.logs(ctx, "alloy"))
	}
	// Refresh request metrics immediately before evaluating the range panels.
	refreshResp, refreshBody := request(http.MethodGet, "/v1/users/me", tokenARead, "ops-profile-read-2")
	if refreshResp.StatusCode != http.StatusOK {
		t.Fatalf("refreshing profile for dashboard evaluation failed: %d %s", refreshResp.StatusCode, refreshBody)
	}
	waitPrometheusQuery(t, ctx, promBase,
		`framework_http_requests_total{service="garden", environment="development", role="api", route="/v1/users/me", status_class="2xx"}`,
		30*time.Second)
	evaluateOpsDashboard(t, ctx, apiDashboard, promBase, lokiBase, false)
	evaluateOpsDashboard(t, ctx, backgroundDashboard, promBase, lokiBase, false)
	streams := mustLokiQuery(t, ctx, lokiBase,
		`{service="garden", environment="development"} | json | correlation_id="ops-trace-1"`)
	roles := map[string]int{}
	for _, stream := range streams {
		roles[stream.Stream["role"]] += len(stream.Values)
	}
	if roles["api"] == 0 || roles["worker"] == 0 {
		t.Fatalf("correlated logs roles = %v, want both api and worker:\n%+v", roles, streams)
	}
	workerStreams := mustLokiQuery(t, ctx, lokiBase,
		`{service="garden", environment="development", role="worker"} | json | correlation_id="ops-trace-1"`)
	if len(workerStreams) == 0 {
		t.Fatal("worker-only correlation query returned no logs")
	}
	for _, stream := range workerStreams {
		if stream.Stream["role"] != "worker" {
			t.Fatalf("worker-only query returned role %q", stream.Stream["role"])
		}
		if len(stream.Values) == 0 || !strings.Contains(stream.Values[0][1], "ops-trace-1") {
			t.Fatalf("worker log line missing correlation ID: %+v", stream.Values)
		}
	}
	allStreams := mustLokiQuery(t, ctx, lokiBase, `{service="garden"}`)
	allowedLokiLabels := map[string]bool{"service": true, "environment": true, "role": true, "app": true}
	for _, stream := range allStreams {
		for label := range stream.Stream {
			if !allowedLokiLabels[label] {
				t.Fatalf("unexpected indexed Loki label %q in stream %v", label, stream.Stream)
			}
		}
	}

	// Enable Rabbit and prove delivery adds broker metrics and correlated logs.
	writeEnv("amqp://framework:framework@rabbitmq:5672/")
	rabbitCtx, rabbitCancel := context.WithTimeout(ctx, 3*time.Minute)
	stack.mustRun(rabbitCtx, "--profile", "rabbit", "up", "-d", "--wait")
	rabbitCancel()
	waitHTTPStatus(t, "ops API ready with Rabbit", apiBase+"/readyz", http.StatusOK, 20*time.Second)
	if !stack.workerReady(ctx) {
		t.Fatalf("worker not ready with Rabbit:\n%s", stack.logs(ctx, "worker"))
	}
	// Recreate monitoring targets after the API/worker containers were recreated.
	restartCtx, restartCancel := context.WithTimeout(ctx, 30*time.Second)
	stack.mustRun(restartCtx, "restart", "prometheus")
	restartCancel()
	waitHTTPStatus(t, "prometheus ready after Rabbit restart", promBase+"/-/ready", http.StatusOK, 20*time.Second)

	deleteResp, deleteBody := request(http.MethodDelete, "/v1/users/me", tokenBWrite, "ops-delete-1")
	if deleteResp.StatusCode != http.StatusNoContent {
		t.Fatalf("ops deletion status = %d: %s", deleteResp.StatusCode, deleteBody)
	}
	waitForIntegration(t, "ops Rabbit deletion consumed", 30*time.Second, func() bool {
		var count int
		err := conn.QueryRow(ctx,
			"SELECT count(*) FROM progress WHERE user_id = $1::uuid", userB,
		).Scan(&count)
		return err == nil && count == 0
	})
	waitPrometheusQuery(t, ctx, promBase,
		`framework_rabbit_publish_total{service="garden", environment="development", role="api", outcome="confirmed"}`,
		30*time.Second)
	waitPrometheusQuery(t, ctx, promBase,
		`framework_rabbit_consume_total{service="garden", environment="development", role="worker", outcome="ack"}`,
		30*time.Second)
	waitPrometheusQuery(t, ctx, promBase,
		`framework_outbox_publish_total{service="garden", environment="development", role="api", event_type="users.deleted.v1", outcome="sent"}`,
		30*time.Second)
	waitLokiQuery(t, ctx, lokiBase,
		`{service="garden", environment="development"} | json | correlation_id="ops-delete-1"`,
		45*time.Second)
	evaluateOptionalBrokerPanels(t, ctx, backgroundDashboard, promBase)

	if labels, err := queryPrometheusLabels(ctx, promBase); err != nil {
		t.Fatalf("query Prometheus label names: %v", err)
	} else {
		forbidden := map[string]bool{
			"correlation_id": true, "request_id": true, "job_id": true,
			"event_id": true, "user_id": true, "export_id": true, "url": true,
		}
		for _, label := range labels {
			if forbidden[label] {
				t.Fatalf("metric label %q must not carry IDs or URLs", label)
			}
		}
	}
}

func validateGeneratedOps(t *testing.T, ctx context.Context, projectDir string) map[string]*opsDashboard {
	t.Helper()
	ops := filepath.Join(projectDir, "ops")
	alloyConfig := filepath.Join(ops, "alloy", "config.alloy")
	for _, args := range [][]string{
		{"validate", "/etc/alloy/config.alloy"},
		{"fmt", "-t", "/etc/alloy/config.alloy"},
	} {
		validateCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		commandArgs := append([]string{
			"run", "--rm",
			"-v", alloyConfig + ":/etc/alloy/config.alloy:ro",
			"grafana/alloy:v1.9.2",
		}, args...)
		cmd := exec.CommandContext(validateCtx, "docker", commandArgs...)
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("alloy %v failed: %v\n%s", args, err, out)
		}
	}
	alloyText, err := os.ReadFile(alloyConfig)
	if err != nil {
		t.Fatalf("read Alloy config: %v", err)
	}
	for _, forbidden := range []string{`target_label = "correlation_id"`, `target_label = "request_id"`, `target_label = "job_id"`, `target_label = "event_id"`} {
		if strings.Contains(string(alloyText), forbidden) {
			t.Fatalf("Alloy config indexes an ID label: %s", forbidden)
		}
	}

	var provider struct {
		Providers []struct {
			Editable bool `yaml:"editable"`
			Options  struct {
				Path string `yaml:"path"`
			} `yaml:"options"`
		} `yaml:"providers"`
	}
	providerBytes, err := os.ReadFile(filepath.Join(ops, "grafana", "provisioning", "dashboards", "dashboards.yaml"))
	if err != nil {
		t.Fatalf("read dashboard provisioning: %v", err)
	}
	if err := yaml.Unmarshal(providerBytes, &provider); err != nil {
		t.Fatalf("parse dashboard provisioning: %v", err)
	}
	if len(provider.Providers) != 1 || !provider.Providers[0].Editable ||
		provider.Providers[0].Options.Path != "/var/lib/grafana/dashboards" {
		t.Fatalf("unexpected dashboard provisioning: %+v", provider)
	}
	var datasources struct {
		Datasources []struct {
			Name string `yaml:"name"`
			UID  string `yaml:"uid"`
		} `yaml:"datasources"`
	}
	datasourceBytes, err := os.ReadFile(filepath.Join(ops, "grafana", "provisioning", "datasources", "datasources.yaml"))
	if err != nil {
		t.Fatalf("read datasource provisioning: %v", err)
	}
	if err := yaml.Unmarshal(datasourceBytes, &datasources); err != nil {
		t.Fatalf("parse datasource provisioning: %v", err)
	}
	uids := map[string]string{}
	for _, source := range datasources.Datasources {
		uids[source.Name] = source.UID
	}
	if uids["Prometheus"] != "${PROMETHEUS_DATASOURCE_UID}" || uids["Loki"] != "${LOKI_DATASOURCE_UID}" {
		t.Fatalf("datasource UIDs are not configurable: %+v", uids)
	}
	scrapeText, err := os.ReadFile(filepath.Join(ops, "prometheus", "scrape.yml"))
	if err != nil {
		t.Fatalf("read Prometheus scrape config: %v", err)
	}
	for _, want := range []string{
		`targets: ["api:9090"]`, `targets: ["worker:9091"]`,
		`role: "api"`, `role: "worker"`, `service: "garden"`, `environment: "development"`,
	} {
		if !strings.Contains(string(scrapeText), want) {
			t.Fatalf("Prometheus scrape config missing %q:\n%s", want, scrapeText)
		}
	}

	dashboards := map[string]*opsDashboard{}
	for _, name := range []string{"api", "background"} {
		data, err := os.ReadFile(filepath.Join(ops, "grafana", "dashboards", name+".json"))
		if err != nil {
			t.Fatalf("read %s dashboard: %v", name, err)
		}
		var dashboard opsDashboard
		if err := json.Unmarshal(data, &dashboard); err != nil {
			t.Fatalf("parse %s dashboard: %v", name, err)
		}
		if dashboard.UID == "" || dashboard.Title == "" || len(dashboard.Panels) == 0 {
			t.Fatalf("%s dashboard is incomplete: %+v", name, dashboard)
		}
		vars := map[string]map[string]any{}
		for _, variable := range dashboard.Templating.List {
			if variableName, ok := variable["name"].(string); ok {
				vars[variableName] = variable
			}
		}
		for _, required := range []string{"prometheus", "loki", "service", "environment", "role", "correlation_id"} {
			if _, ok := vars[required]; !ok {
				t.Fatalf("%s dashboard missing variable %q", name, required)
			}
		}
		for _, datasourceVar := range []string{"prometheus", "loki"} {
			if vars[datasourceVar]["type"] != "datasource" {
				t.Fatalf("%s dashboard %s variable is not a datasource selector", name, datasourceVar)
			}
		}
		titles := map[string]bool{}
		for _, panel := range dashboard.Panels {
			titles[panel.Title] = true
			if uid, ok := panel.Datasource["uid"].(string); ok && !strings.HasPrefix(uid, "${") {
				t.Fatalf("%s dashboard panel %q hardcodes datasource UID %q", name, panel.Title, uid)
			}
			if len(panel.Targets) == 0 {
				t.Fatalf("%s dashboard panel %q has no targets", name, panel.Title)
			}
			for _, target := range panel.Targets {
				expr := target.Expr
				if expr == "" {
					t.Fatalf("%s dashboard panel %q has empty query", name, panel.Title)
				}
				if !strings.Contains(expr, `service="$service"`) ||
					!strings.Contains(expr, `environment="$environment"`) {
					t.Fatalf("%s dashboard panel %q does not filter service/environment: %s", name, panel.Title, expr)
				}
				if panel.Title != "Correlated logs (all roles)" &&
					!strings.Contains(expr, `role="$role"`) &&
					!strings.Contains(expr, `role="api"`) &&
					!strings.Contains(expr, `role="worker"`) {
					t.Fatalf("%s dashboard panel %q does not filter role: %s", name, panel.Title, expr)
				}
				if panel.Type == "logs" && !strings.Contains(expr, "correlation_id") {
					t.Fatalf("%s dashboard log panel %q is not correlation-filtered: %s", name, panel.Title, expr)
				}
			}
		}
		requiredAPI := []string{"Request rate", "Request p95 latency", "5xx responses", "MCP failures", "API pool waits", "Process memory", "Correlated API logs", "Correlated logs (all roles)"}
		requiredBackground := []string{
			"Worker health", "Worker pool waits", "River queue depth", "River oldest ready age",
			"Job duration p95", "Job retries", "Job failures", "Outbox pending (API relay)",
			"Outbox oldest pending age (API relay)", "Outbox publishes (API relay)",
			"Rabbit publishes (optional RabbitMQ)", "Rabbit consumes (optional RabbitMQ)",
			"Correlated worker logs", "Correlated logs (all roles)", "River scrape health",
		}
		required := requiredAPI
		if name == "background" {
			required = requiredBackground
		}
		for _, title := range required {
			if !titles[title] {
				t.Fatalf("%s dashboard missing panel %q", name, title)
			}
		}
		dashboards[name] = &dashboard
	}
	return dashboards
}

func evaluateOpsDashboard(
	t *testing.T,
	ctx context.Context,
	dashboard *opsDashboard,
	promBase, lokiBase string,
	brokerEnabled bool,
) {
	t.Helper()
	variables := map[string]string{
		"service":        "garden",
		"environment":    "development",
		"role":           "api",
		"correlation_id": ".*",
	}
	if dashboard.UID == "framework-background" {
		variables["role"] = "worker"
	}
	for _, panel := range dashboard.Panels {
		optionalBroker := strings.Contains(panel.Title, "optional RabbitMQ")
		for _, target := range panel.Targets {
			expr := substituteDashboardExpr(target.Expr, variables)
			if panel.Type == "logs" {
				waitLokiQuery(t, ctx, lokiBase, expr, 30*time.Second)
				continue
			}
			if optionalBroker && !brokerEnabled {
				results, err := queryPrometheus(ctx, promBase, expr)
				if err != nil {
					t.Fatalf("query optional panel %q: %v", panel.Title, err)
				}
				if len(results) != 0 {
					t.Fatalf("optional panel %q returned broker-free samples: %+v", panel.Title, results)
				}
				continue
			}
			waitPrometheusQuery(t, ctx, promBase, expr, 30*time.Second)
		}
	}
}

func evaluateOptionalBrokerPanels(t *testing.T, ctx context.Context, dashboard *opsDashboard, promBase string) {
	t.Helper()
	variables := map[string]string{
		"service":        "garden",
		"environment":    "development",
		"role":           "worker",
		"correlation_id": ".*",
	}
	for _, panel := range dashboard.Panels {
		if !strings.Contains(panel.Title, "optional RabbitMQ") {
			continue
		}
		for _, target := range panel.Targets {
			waitPrometheusQuery(t, ctx, promBase, substituteDashboardExpr(target.Expr, variables), 30*time.Second)
		}
	}
}

func substituteDashboardExpr(expr string, values map[string]string) string {
	replacements := []string{
		"${service}", values["service"], "$service", values["service"],
		"${environment}", values["environment"], "$environment", values["environment"],
		"${role}", values["role"], "$role", values["role"],
		"${correlation_id}", values["correlation_id"], "$correlation_id", values["correlation_id"],
		"$__rate_interval", "5m",
	}
	return strings.NewReplacer(replacements...).Replace(expr)
}

func queryPrometheus(ctx context.Context, base, expr string) ([]opsQueryResult, error) {
	params := url.Values{}
	params.Set("query", expr)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		base+"/api/v1/query?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var decoded struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string           `json:"resultType"`
			Result     []opsQueryResult `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return nil, err
	}
	if decoded.Status != "success" {
		return nil, fmt.Errorf("prometheus error: %s", decoded.Error)
	}
	return decoded.Data.Result, nil
}

func queryPrometheusLabels(ctx context.Context, base string) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/labels", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var decoded struct {
		Status string   `json:"status"`
		Error  string   `json:"error"`
		Data   []string `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return nil, err
	}
	if decoded.Status != "success" {
		return nil, fmt.Errorf("prometheus labels error: %s", decoded.Error)
	}
	return decoded.Data, nil
}

func waitPrometheusQuery(t *testing.T, ctx context.Context, base, expr string, timeout time.Duration) []opsQueryResult {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	var lastResults []opsQueryResult
	for {
		results, err := queryPrometheus(ctx, base, expr)
		lastResults = results
		if err == nil && len(results) > 0 && finiteQueryResults(expr, results) {
			return results
		}
		lastErr = err
		if time.Now().After(deadline) {
			up, _ := queryPrometheus(ctx, base, "up")
			upJSON, _ := json.Marshal(up)
			resultsJSON, _ := json.Marshal(lastResults)
			t.Fatalf("timed out waiting for Prometheus query %s (last error: %v, results=%s, up=%s)", expr, lastErr, resultsJSON, upJSON)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func finiteQueryResults(expr string, results []opsQueryResult) bool {
	allowNaN := strings.Contains(expr, "histogram_quantile")
	hasFinite := false
	for _, result := range results {
		if len(result.Value) != 2 {
			return false
		}
		value, ok := result.Value[1].(string)
		if !ok {
			return false
		}
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsInf(parsed, 0) {
			return false
		}
		if math.IsNaN(parsed) {
			if !allowNaN {
				return false
			}
			continue
		}
		hasFinite = true
	}
	return hasFinite
}

func mustLokiQuery(t *testing.T, ctx context.Context, base, logQL string) []opsLokiStream {
	t.Helper()
	streams, err := queryLoki(ctx, base, logQL)
	if err != nil {
		t.Fatalf("Loki query %s: %v", logQL, err)
	}
	return streams
}

func queryLoki(ctx context.Context, base, logQL string) ([]opsLokiStream, error) {
	now := time.Now()
	params := url.Values{}
	params.Set("query", logQL)
	params.Set("start", strconv.FormatInt(now.Add(-30*time.Minute).UnixNano(), 10))
	params.Set("end", strconv.FormatInt(now.Add(time.Minute).UnixNano(), 10))
	params.Set("limit", "500")
	params.Set("direction", "backward")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		base+"/loki/api/v1/query_range?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("loki status %d: %s", resp.StatusCode, body)
	}
	var decoded struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []opsLokiStream `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return nil, err
	}
	if decoded.Status != "success" {
		return nil, fmt.Errorf("loki error: %s", decoded.Error)
	}
	return decoded.Data.Result, nil
}

func waitLokiQuery(t *testing.T, ctx context.Context, base, logQL string, timeout time.Duration) []opsLokiStream {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastLen int
	var lastErr error
	for {
		streams, err := queryLoki(ctx, base, logQL)
		if err != nil {
			lastErr = err
		} else {
			lastLen = 0
			for _, stream := range streams {
				lastLen += len(stream.Values)
			}
			if lastLen > 0 {
				return streams
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for Loki query %s (last lines=%d last error=%v)", logQL, lastLen, lastErr)
		}
		time.Sleep(300 * time.Millisecond)
	}
}
