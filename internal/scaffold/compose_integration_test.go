package scaffold

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/identity/authtest"
)

func TestGeneratedComposeStack(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_COMPOSE") != "1" {
		t.Skip("FRAMEWORK_TEST_COMPOSE is not set; run make test-compose")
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

	projectDir, err := os.MkdirTemp("", "framework-compose-project-")
	if err != nil {
		t.Fatalf("create compose project directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(projectDir) })
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "init", "example.com/garden")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "get", "-tool", FrameworkModule+"/cmd/framework@"+candidateVersion)
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "tool", "framework", "init", "--with", "users")
	runTestCommand(t, ctx, projectDir, baseEnv, "go", "mod", "vendor")

	provider := authtest.NewPublic("compose-web", "compose-web-secret")
	t.Cleanup(provider.Close)
	issuerTLS := startPublicIssuerTLSProxy(t, provider)
	t.Cleanup(issuerTLS.Close)
	issuerBase := fmt.Sprintf("https://host.docker.internal:%d", issuerTLS.Port())
	provider.SetPublicBaseURL(issuerBase)
	caPEM := issuerTLS.CAPEM()
	if err := os.WriteFile(filepath.Join(projectDir, "test-ca.pem"), caPEM, 0o644); err != nil {
		t.Fatalf("write test CA: %v", err)
	}

	apiPort := addrPort(t, freeLoopbackAddr(t))
	pgPort := addrPort(t, freeLoopbackAddr(t))
	rabbitPort := addrPort(t, freeLoopbackAddr(t))
	suffix := randomSuffix(t)
	projectName := "framework-compose-" + suffix
	apiAudience := "https://api.compose.test/v1"

	override := `services:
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
`
	if err := os.WriteFile(filepath.Join(projectDir, "compose.test.yaml"), []byte(override), 0o644); err != nil {
		t.Fatalf("write compose override: %v", err)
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
			"DATABASE_URL=postgres://garden:garden@127.0.0.1:" + pgPort + "/garden?sslmode=disable",
			"API_AUDIENCE=" + apiAudience,
			"API_ALLOWED_CLIENTS=compose-api-client",
			"MCP_ISSUER=" + provider.Issuer,
			"MCP_RESOURCE=http://127.0.0.1:" + apiPort + "/mcp",
			"MCP_ALLOWED_CLIENTS=compose-mcp-client",
			"AUTH_ISSUER=" + provider.Issuer,
			"AUTH_CLIENT_ID=compose-web",
			"AUTH_CLIENT_SECRET=compose-web-secret",
			"AUTH_REDIRECT_URL=http://127.0.0.1:" + apiPort + "/auth/callback",
			"AUTH_LOGOUT_REDIRECT_URL=http://127.0.0.1:" + apiPort + "/",
			"AUTH_COOKIE_SECURE=false",
			"AUTH_HTTP_TIMEOUT=5s",
			"SHUTDOWN_TIMEOUT=5s",
			"SHUTDOWN_GRACE_PERIOD=10s",
			"SERVICE_NAME=compose-test",
			"APP_VERSION=compose-test",
			"ENVIRONMENT=test",
			"LOG_LEVEL=info",
			"LOG_FORMAT=json",
			"PROGRESS_QUEUE=progress.compose.custom",
		}
		if rabbitURL != "" {
			lines = append(lines, "COMPOSE_RABBIT_URL="+rabbitURL)
		}
		if err := os.WriteFile(filepath.Join(projectDir, ".env"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatalf("write compose .env: %v", err)
		}
	}
	writeEnv("")

	// A failed migration keeps both long-running services from starting.
	brokenMigration := filepath.Join(projectDir, "internal", "db", "migrations", "00008_broken.sql")
	if err := os.WriteFile(brokenMigration, []byte(`-- +goose Up
INSERT INTO missing_migration_table VALUES (1);
-- +goose Down
SELECT 1;
`), 0o644); err != nil {
		t.Fatalf("write broken migration: %v", err)
	}
	buildCtx, buildCancel := context.WithTimeout(ctx, 5*time.Minute)
	stack.mustRun(buildCtx, "build")
	buildCancel()
	upCtx, upCancel := context.WithTimeout(ctx, 2*time.Minute)
	_, upErr := stack.run(upCtx, "up", "--exit-code-from", "migrate", "migrate")
	upCancel()
	if upErr == nil {
		t.Fatal("migration with a failing SQL statement unexpectedly succeeded")
	}
	blockCtx, blockCancel := context.WithTimeout(ctx, 45*time.Second)
	_, _ = stack.run(blockCtx, "up", "-d", "api", "worker")
	blockCancel()
	running := stack.runningServices(ctx)
	for _, service := range []string{"api", "worker"} {
		if strings.Contains("\n"+running+"\n", "\n"+service+"\n") {
			t.Fatalf("%s started despite failed migration; running services:\n%s", service, running)
		}
	}
	downCtx, downCancel := context.WithTimeout(ctx, time.Minute)
	stack.mustRun(downCtx, "down", "-v", "--remove-orphans")
	downCancel()
	if err := os.Remove(brokenMigration); err != nil {
		t.Fatalf("remove broken migration: %v", err)
	}

	// Clean boot without the Rabbit profile.
	cleanCtx, cleanCancel := context.WithTimeout(ctx, 5*time.Minute)
	if out, err := stack.run(cleanCtx, "up", "-d", "--build", "--wait"); err != nil {
		cleanCancel()
		t.Fatalf("clean compose up failed: %v\n%s\napi logs:\n%s\nworker logs:\n%s\nmigrate logs:\n%s",
			err, out,
			stack.bestEffortLogs("api"),
			stack.bestEffortLogs("worker"),
			stack.bestEffortLogs("migrate"))
	}
	cleanCancel()
	apiURL := "http://127.0.0.1:" + apiPort
	waitHTTPStatus(t, "compose API ready", apiURL+"/readyz", http.StatusOK, 20*time.Second)
	if !stack.workerReady(ctx) {
		t.Fatalf("worker was not ready:\n%s", stack.logs(ctx, "worker"))
	}
	imageIDs := stack.consistentImageIDs(ctx)
	if len(imageIDs) != 1 {
		t.Fatalf("service images differ: %v", imageIDs)
	}

	apiPorts := stack.publishedPorts(ctx, "api")
	if len(apiPorts["8080/tcp"]) == 0 || apiPorts["8080/tcp"][0].HostPort != apiPort {
		t.Fatalf("API 8080 bindings = %+v, want host port %s", apiPorts["8080/tcp"], apiPort)
	}
	if len(apiPorts["9090/tcp"]) != 0 {
		t.Fatalf("API admin port is published: %+v", apiPorts["9090/tcp"])
	}
	workerPorts := stack.publishedPorts(ctx, "worker")
	if len(workerPorts["9091/tcp"]) != 0 {
		t.Fatalf("worker admin port is published: %+v", workerPorts["9091/tcp"])
	}
	apiMetrics := stack.mustExec(ctx, "api", "wget", "-q", "-O", "-", "http://127.0.0.1:9090/metrics")
	workerMetrics := stack.mustExec(ctx, "worker", "wget", "-q", "-O", "-", "http://127.0.0.1:9091/metrics")
	if !strings.Contains(apiMetrics, "framework_http_requests_total") {
		t.Fatal("API private metrics missing HTTP instruments")
	}
	if !strings.Contains(workerMetrics, "framework_river_jobs_scrape_ok") {
		t.Fatal("worker private metrics missing River instruments")
	}

	conn, err := pgx.Connect(ctx, fmt.Sprintf(
		"postgres://garden:garden@127.0.0.1:%s/garden?sslmode=disable", pgPort,
	))
	if err != nil {
		t.Fatalf("connect compose Postgres from host: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	userA := "a0000000-0000-4000-8000-000000000001"
	userB := "a0000000-0000-4000-8000-000000000002"
	if _, err := conn.Exec(ctx,
		"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Compose Export'), ($2::uuid, 'Compose Delete')",
		userA, userB,
	); err != nil {
		t.Fatalf("seed compose profiles: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, 'compose-a', $2::uuid), ($1, 'compose-b', $3::uuid)",
		provider.Issuer, userA, userB,
	); err != nil {
		t.Fatalf("seed compose bindings: %v", err)
	}
	if _, err := conn.Exec(ctx,
		"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 12)", userB,
	); err != nil {
		t.Fatalf("seed compose progress: %v", err)
	}
	tokenAWrite := provider.MintAccessToken(
		"compose-a", "compose-api-client", apiAudience,
		[]string{identity.APIScopeProfileWrite}, time.Now().Add(time.Hour),
	)
	tokenARead := provider.MintAccessToken(
		"compose-a", "compose-api-client", apiAudience,
		[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
	)
	tokenBWrite := provider.MintAccessToken(
		"compose-b", "compose-api-client", apiAudience,
		[]string{identity.APIScopeProfileWrite}, time.Now().Add(time.Hour),
	)
	client := &http.Client{Timeout: 5 * time.Second}
	request := func(method, path, token, requestID string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, apiURL+path, nil)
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

	exportResp, exportBody := request(
		http.MethodPost, "/v1/users/me/exports", tokenAWrite, "compose-export-1",
	)
	if exportResp.StatusCode != http.StatusAccepted {
		t.Fatalf("compose export status = %d: %s", exportResp.StatusCode, exportBody)
	}
	var export struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(exportBody, &export); err != nil {
		t.Fatalf("decode compose export: %v", err)
	}
	waitForIntegration(t, "compose export ready without Rabbit", 20*time.Second, func() bool {
		resp, body := request(http.MethodGet, "/v1/users/me/exports/"+export.ID, tokenARead, "")
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var result struct {
			Status  string `json:"status"`
			Profile *struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"profile"`
		}
		return json.Unmarshal(body, &result) == nil &&
			result.Status == "ready" && result.Profile != nil &&
			result.Profile.ID == userA && result.Profile.Name == "Compose Export"
	})
	apiLogs := stack.logs(ctx, "api")
	workerLogs := stack.logs(ctx, "worker")
	if !strings.Contains(apiLogs, `"correlation_id":"compose-export-1"`) ||
		!strings.Contains(apiLogs, `"route":"/v1/users/me/exports"`) {
		t.Fatalf("API log missing correlated export request:\n%s", apiLogs)
	}
	if !strings.Contains(workerLogs, `"correlation_id":"compose-export-1"`) ||
		!strings.Contains(workerLogs, `"job_kind":"users.export"`) {
		t.Fatalf("worker log missing correlated export job:\n%s", workerLogs)
	}

	// Restart each long-running service independently and verify persistence,
	// graceful exit code and that the issuer stayed available.
	apiID := strings.TrimSpace(stack.mustRun(ctx, "ps", "-q", "api"))
	if err := stack.stopAndCheckZero(ctx, "api", apiID); err != nil {
		t.Fatalf("stop api: %v", err)
	}
	stack.mustRun(ctx, "start", "api")
	waitHTTPStatus(t, "compose API ready after restart", apiURL+"/readyz", http.StatusOK, 20*time.Second)
	exitResp, exitBody := request(http.MethodGet, "/v1/users/me/exports/"+export.ID, tokenARead, "")
	if exitResp.StatusCode != http.StatusOK || !strings.Contains(string(exitBody), `"status":"ready"`) {
		t.Fatalf("export after API restart = %d %s", exitResp.StatusCode, exitBody)
	}

	workerID := strings.TrimSpace(stack.mustRun(ctx, "ps", "-q", "worker"))
	if err := stack.stopAndCheckZero(ctx, "worker", workerID); err != nil {
		t.Fatalf("stop worker: %v", err)
	}
	healthResp, _ := request(http.MethodGet, "/healthz", "", "")
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("API health while worker stopped = %d, want 200", healthResp.StatusCode)
	}
	stack.mustRun(ctx, "start", "worker")
	waitForIntegration(t, "worker ready after restart", 20*time.Second, func() bool {
		return stack.workerReady(ctx)
	})
	if healthResp, _ := request(http.MethodGet, "/healthz", "", ""); healthResp.StatusCode != http.StatusOK {
		t.Fatalf("API health after worker restart = %d, want 200", healthResp.StatusCode)
	}

	// Enable Rabbit and prove the custom progress queue binding, durable queue
	// state across broker container replacement, and correlated logs.
	writeEnv("amqp://framework:framework@rabbitmq:5672/")
	rabbitCtx, rabbitCancel := context.WithTimeout(ctx, 3*time.Minute)
	stack.mustRun(rabbitCtx, "--profile", "rabbit", "up", "-d", "--force-recreate", "--wait", "rabbitmq", "api", "worker")
	rabbitCancel()
	waitHTTPStatus(t, "compose API ready with Rabbit", apiURL+"/readyz", http.StatusOK, 20*time.Second)
	waitForIntegration(t, "worker progress listener started on custom queue", 20*time.Second, func() bool {
		workerLogs := stack.logs(ctx, "worker")
		return strings.Contains(workerLogs, `"msg":"worker listener started"`) &&
			strings.Contains(workerLogs, `"queue":"progress.compose.custom"`)
	})
	workerID = strings.TrimSpace(stack.mustRun(ctx, "ps", "-q", "worker"))
	if err := stack.stopAndCheckZero(ctx, "worker", workerID); err != nil {
		t.Fatalf("stop worker before durable broker test: %v", err)
	}
	deleteResp, deleteBody := request(
		http.MethodDelete, "/v1/users/me", tokenBWrite, "compose-delete-1",
	)
	if deleteResp.StatusCode != http.StatusNoContent {
		t.Fatalf("compose deletion status = %d: %s", deleteResp.StatusCode, deleteBody)
	}
	waitForIntegration(t, "outbox deletion published while worker stopped", 20*time.Second, func() bool {
		var status string
		err := conn.QueryRow(ctx,
			"SELECT status::text FROM outbox_events WHERE correlation_id = 'compose-delete-1'",
		).Scan(&status)
		return err == nil && status == "sent"
	})
	if count := progressCountForCompose(t, ctx, conn, userB); count != 1 {
		t.Fatalf("progress rows while worker stopped = %d, want 1", count)
	}
	// Recreate the broker container without removing its named volume; stable
	// hostname keeps the node identity so the durable queue survives.
	recreateCtx, recreateCancel := context.WithTimeout(ctx, 2*time.Minute)
	stack.mustRun(recreateCtx, "--profile", "rabbit", "up", "-d", "--force-recreate", "--wait", "rabbitmq")
	recreateCancel()
	stack.mustRun(ctx, "start", "worker")
	waitForIntegration(t, "durable deletion survives broker replacement", 30*time.Second, func() bool {
		return progressCountForCompose(t, ctx, conn, userB) == 0
	})
	waitForIntegration(t, "Rabbit deletion logs correlated", 10*time.Second, func() bool {
		apiLogs := stack.logs(ctx, "api")
		workerLogs := stack.logs(ctx, "worker")
		return strings.Contains(apiLogs, `"correlation_id":"compose-delete-1"`) &&
			strings.Contains(apiLogs, `"msg":"outbox delivery completed"`) &&
			strings.Contains(workerLogs, `"correlation_id":"compose-delete-1"`) &&
			strings.Contains(workerLogs, `"msg":"rabbit message delivery completed"`)
	})
	if provider.Port() == 0 {
		t.Fatal("local issuer stopped running")
	}
}

type composeStack struct {
	t        *testing.T
	dir      string
	project  string
	baseArgs []string
}

func (s *composeStack) run(ctx context.Context, args ...string) (string, error) {
	s.t.Helper()
	commandArgs := []string{"compose", "-p", s.project}
	commandArgs = append(commandArgs, s.baseArgs...)
	commandArgs = append(commandArgs, args...)
	command := exec.CommandContext(ctx, "docker", commandArgs...)
	command.Dir = s.dir
	out, err := command.CombinedOutput()
	return string(out), err
}

func (s *composeStack) mustRun(ctx context.Context, args ...string) string {
	s.t.Helper()
	out, err := s.run(ctx, args...)
	if err != nil {
		s.t.Fatalf("docker %v failed: %v\n%s", args, err, out)
	}
	return out
}

func (s *composeStack) mustExec(ctx context.Context, service string, args ...string) string {
	s.t.Helper()
	execArgs := append([]string{"exec", "-T", service}, args...)
	execCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	return s.mustRun(execCtx, execArgs...)
}

func (s *composeStack) workerReady(ctx context.Context) bool {
	execCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := s.run(execCtx, "exec", "-T", "worker", "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9091/readyz")
	return err == nil
}

func (s *composeStack) logs(ctx context.Context, service string) string {
	s.t.Helper()
	logCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := s.run(logCtx, "logs", "--no-color", "--no-log-prefix", service)
	if err != nil {
		s.t.Fatalf("read %s logs: %v\n%s", service, err, out)
	}
	return out
}

type publishedPort struct {
	HostPort string `json:"HostPort"`
}

func (s *composeStack) publishedPorts(ctx context.Context, service string) map[string][]publishedPort {
	s.t.Helper()
	inspectCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	id := strings.TrimSpace(s.mustRun(inspectCtx, "ps", "-q", service))
	if id == "" {
		s.t.Fatalf("%s container ID is empty", service)
	}
	out, err := exec.CommandContext(inspectCtx, "docker", "inspect", "-f", "{{json .NetworkSettings.Ports}}", id).CombinedOutput()
	if err != nil {
		s.t.Fatalf("inspect %s ports: %v\n%s", service, err, out)
	}
	ports := make(map[string][]publishedPort)
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(out))), &ports); err != nil {
		s.t.Fatalf("decode %s ports %q: %v", service, out, err)
	}
	return ports
}

func (s *composeStack) bestEffortLogs(service string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := s.run(ctx, "logs", "--no-color", "--no-log-prefix", service)
	if err != nil {
		return out + "\n" + err.Error()
	}
	return out
}

func (s *composeStack) runningServices(ctx context.Context) string {
	s.t.Helper()
	cmd := exec.CommandContext(ctx, "docker", "ps",
		"--filter", "label=com.docker.compose.project="+s.project,
		"--format", `{{.Label "com.docker.compose.service"}}`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		s.t.Fatalf("list compose containers: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

func (s *composeStack) stopAndCheckZero(ctx context.Context, service, containerID string) error {
	s.t.Helper()
	stopCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := s.run(stopCtx, "stop", service)
	if err != nil {
		return fmt.Errorf("compose stop %s: %w\n%s", service, err, out)
	}
	if containerID == "" {
		return fmt.Errorf("%s container ID is empty", service)
	}
	inspect := exec.CommandContext(stopCtx, "docker", "inspect", "-f", "{{.State.ExitCode}}", containerID)
	code, err := inspect.CombinedOutput()
	if err != nil {
		return fmt.Errorf("inspect %s exit code: %w\n%s", service, err, code)
	}
	if strings.TrimSpace(string(code)) != "0" {
		return fmt.Errorf("%s exit code = %s, want 0", service, strings.TrimSpace(string(code)))
	}
	return nil
}

func (s *composeStack) consistentImageIDs(ctx context.Context) map[string]struct{} {
	s.t.Helper()
	ids := make(map[string]struct{})
	for _, service := range []string{"migrate", "api", "worker"} {
		inspectCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		id := strings.TrimSpace(s.mustRun(inspectCtx, "ps", "-aq", service))
		cancel()
		if id == "" {
			s.t.Fatalf("%s container ID is empty", service)
		}
		inspectCtx, cancel = context.WithTimeout(ctx, 20*time.Second)
		out, err := exec.CommandContext(inspectCtx, "docker", "inspect", "-f", "{{.Image}}", id).CombinedOutput()
		cancel()
		if err != nil {
			s.t.Fatalf("inspect %s image: %v\n%s", service, err, out)
		}
		ids[strings.TrimSpace(string(out))] = struct{}{}
	}
	return ids
}

func progressCountForCompose(t *testing.T, ctx context.Context, conn *pgx.Conn, userID string) int {
	t.Helper()
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userID).Scan(&count); err != nil {
		t.Fatalf("count progress for %s: %v", userID, err)
	}
	return count
}

func addrPort(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("parse address %q: %v", addr, err)
	}
	return port
}

func waitHTTPStatus(t *testing.T, description, url string, want int, timeout time.Duration) {
	t.Helper()
	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(timeout)
	var lastStatus int
	var lastErr error
	for {
		resp, err := client.Get(url)
		if err == nil {
			lastStatus = resp.StatusCode
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s (%s): status=%d err=%v", description, url, lastStatus, lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type publicIssuerTLS struct {
	server   *http.Server
	listener net.Listener
	caPEM    []byte
}

func (p *publicIssuerTLS) Port() int {
	return p.listener.Addr().(*net.TCPAddr).Port
}

func (p *publicIssuerTLS) CAPEM() []byte {
	return append([]byte(nil), p.caPEM...)
}

func (p *publicIssuerTLS) Close() {
	_ = p.server.Close()
}

func startPublicIssuerTLSProxy(t *testing.T, provider *authtest.Provider) *publicIssuerTLS {
	t.Helper()
	upstream, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", provider.Port()))
	if err != nil {
		t.Fatalf("parse issuer upstream: %v", err)
	}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "framework compose test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA certificate: %v", err)
	}
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "host.docker.internal"},
		DNSNames:     []string{"host.docker.internal", "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(leafKey)})
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load issuer TLS keypair: %v", err)
	}
	listener, err := tls.Listen("tcp", "0.0.0.0:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("listen for public issuer TLS proxy: %v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	server := &http.Server{Handler: proxy, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return &publicIssuerTLS{server: server, listener: listener, caPEM: caPEM}
}
