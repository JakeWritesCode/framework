package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/identity/authtest"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/config"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/progress"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/events"
	"github.com/JakeWritesCode/framework/outbox"
	"github.com/JakeWritesCode/framework/postgres"
	"github.com/JakeWritesCode/framework/problem"
	"github.com/JakeWritesCode/framework/rabbit"
	"github.com/JakeWritesCode/framework/telemetry"
)

const (
	hostTestUserID      = "33333333-3333-4333-8333-333333333333"
	hostTestSecretToken = "mcp-secret-token"
	hostTestAPIClient   = "test-api-client"
	hostTestMCPClient   = "test-mcp-client"
	hostTestAPIAudience = "https://api.example.test/v1"
	hostTestMCPResource = "https://mcp.example.test/mcp"
	hostTestPoolName    = "test-pool"
	hostTestServiceName = "garden-test"
	hostTestVersion     = "test-version"
	hostTestEnvironment = "test"
)

func TestTwoHostsRunConcurrentlyWithoutCollectorCollisions(t *testing.T) {
	dsn := newTestDatabase(t)
	cancel := startConcurrentHosts(t, dsn)
	defer cancel()
}

func startConcurrentHosts(t *testing.T, dsn string) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	start := make(chan struct{})
	configs := []config.Config{hostTestConfig(t, dsn), hostTestConfig(t, dsn)}
	hosts := make([]*host, len(configs))
	errs := make([]error, len(configs))
	var wg sync.WaitGroup
	for i := range hosts {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			hosts[index], errs[index] = newHost(context.Background(), configs[index], hostOptions{
				Logger: hostTestLogger(&syncBuffer{}),
			})
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			cancel()
			t.Fatalf("create host %d: %v", i, err)
		}
	}

	serveErrs := make(chan error, len(hosts))
	for _, h := range hosts {
		go func(h *host) {
			serveErrs <- h.serve(ctx)
		}(h)
	}
	t.Cleanup(func() {
		cancel()
		for i := 0; i < len(hosts); i++ {
			select {
			case err := <-serveErrs:
				if err != nil {
					t.Errorf("serve host: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Errorf("host did not stop")
			}
		}
	})

	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for _, h := range hosts {
		resp, err := client.Get("http://" + h.httpAddr + "/healthz")
		for err != nil && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
			resp, err = client.Get("http://" + h.httpAddr + "/healthz")
		}
		if err != nil {
			t.Fatalf("host health check: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("host health status = %d, want %d", resp.StatusCode, http.StatusOK)
		}

		metricsResp, err := client.Get("http://" + h.adminAddr + "/metrics")
		if err != nil {
			t.Fatalf("scrape admin metrics: %v", err)
		}
		body, err := io.ReadAll(metricsResp.Body)
		_ = metricsResp.Body.Close()
		if err != nil {
			t.Fatalf("read admin metrics: %v", err)
		}
		if metricsResp.StatusCode != http.StatusOK {
			t.Fatalf("metrics status = %d, want %d", metricsResp.StatusCode, http.StatusOK)
		}
		text := string(body)
		for _, metric := range []string{"go_goroutines", "process_resident_memory_bytes", "framework_http_requests_total"} {
			if !strings.Contains(text, metric) {
				t.Fatalf("metrics output missing %q", metric)
			}
		}
	}
	t.Cleanup(cancel)
	return cancel
}

func TestHostRecordsPanicDenialAndToolOutcomeWithoutSecrets(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)

	var logs syncBuffer
	logger := hostTestLogger(&logs)
	env := newHostTestEnv(t, dsn)
	cfg := env.cfg
	cfg.Log.JSON = true

	var h *host
	h, err := newHost(context.Background(), cfg, hostOptions{
		Logger: logger,
		ExtraRoutes: func(router chi.Router) {
			router.Get("/panic", func(http.ResponseWriter, *http.Request) {
				panic("boom " + hostTestSecretToken)
			})
		},
	})
	if err != nil {
		t.Fatalf("create host: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- h.serve(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("host did not stop")
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}

	panicReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+h.httpAddr+"/panic", nil)
	if err != nil {
		t.Fatalf("build panic request: %v", err)
	}
	panicReq.Header.Set("Authorization", "Bearer http-secret-token")
	panicReq.Header.Set("Cookie", "session=secret-cookie")
	panicResp, err := client.Do(panicReq)
	if err != nil {
		t.Fatalf("panic request: %v", err)
	}
	panicBody, _ := io.ReadAll(panicResp.Body)
	_ = panicResp.Body.Close()
	if panicResp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want %d: %s", panicResp.StatusCode, http.StatusInternalServerError, panicBody)
	}
	if panicResp.Header.Get("Content-Type") != problem.ContentType {
		t.Fatalf("panic Content-Type = %q, want %q", panicResp.Header.Get("Content-Type"), problem.ContentType)
	}
	if panicResp.Header.Get(telemetry.RequestIDHeader) == "" {
		t.Fatal("panic response has no request ID header")
	}
	if strings.Contains(string(panicBody), "http-secret-token") || strings.Contains(string(panicBody), "secret-cookie") {
		t.Fatalf("panic response leaked credentials: %s", panicBody)
	}

	denialReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+h.httpAddr+"/v1/users/me", nil)
	if err != nil {
		t.Fatalf("build denial request: %v", err)
	}
	denialReq.Header.Set("Authorization", "Bearer denied-secret-token")
	denialReq.Header.Set("Cookie", "session=denied-cookie")
	denialResp, err := client.Do(denialReq)
	if err != nil {
		t.Fatalf("denial request: %v", err)
	}
	denialBody, _ := io.ReadAll(denialResp.Body)
	_ = denialResp.Body.Close()
	if denialResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("denial status = %d, want %d: %s", denialResp.StatusCode, http.StatusUnauthorized, denialBody)
	}
	if denialResp.Header.Get(telemetry.RequestIDHeader) == "" {
		t.Fatal("denial response has no request ID header")
	}

	if _, err := h.pool.Exec(
		context.Background(),
		"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Ada Lovelace')",
		hostTestUserID,
	); err != nil {
		t.Fatalf("seed profile: %v", err)
	}
	if _, err := h.pool.Exec(
		context.Background(),
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
		env.provider.Issuer,
		"host-user",
		hostTestUserID,
	); err != nil {
		t.Fatalf("seed binding: %v", err)
	}
	if _, err := h.pool.Exec(context.Background(), "ALTER TABLE profiles RENAME TO profiles_unavailable"); err != nil {
		t.Fatalf("disable profile table: %v", err)
	}
	token := env.provider.MintAccessToken(
		"host-user",
		hostTestMCPClient,
		cfg.MCP.Resource,
		[]string{identity.MCPScopeProfileRead},
		time.Now().Add(time.Hour),
	)
	session := connectHostMCP(t, h.httpAddr, token)
	toolResult, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "get_my_profile"})
	if err != nil {
		t.Fatalf("call get_my_profile: %v", err)
	}
	if !toolResult.IsError {
		t.Fatalf("get_my_profile result = %+v, want error", toolResult)
	}
	if err := session.Close(); err != nil {
		t.Fatalf("close MCP session: %v", err)
	}

	waitFor(t, "expected HTTP completion logs", func() bool {
		records := parseJSONLogs(t, logs.String())
		return findLog(records, func(record map[string]any) bool {
			return record["msg"] == "http request completed" && record["route"] == "/panic"
		}) != nil && findLog(records, func(record map[string]any) bool {
			return record["msg"] == "http request completed" && record["route"] == "/v1/users/me"
		}) != nil && findLog(records, func(record map[string]any) bool {
			return record["msg"] == "http request completed" && record["route"] == "/mcp"
		}) != nil
	})

	waitFor(t, "expected MCP tool log", func() bool {
		records := parseJSONLogs(t, logs.String())
		return findLog(records, func(record map[string]any) bool {
			return record["msg"] == "mcp tool call completed" && record["tool"] == "get_my_profile"
		}) != nil
	})

	waitFor(t, "expected HTTP 500 metric", func() bool {
		return counterValue(t, h.registry, "framework_http_requests_total", map[string]string{
			"method": "GET", "route": "/panic", "status_class": "5xx",
		}) == 1
	})
	waitFor(t, "expected HTTP 401 metric", func() bool {
		return counterValue(t, h.registry, "framework_http_requests_total", map[string]string{
			"method": "GET", "route": "/v1/users/me", "status_class": "4xx",
		}) == 1
	})
	waitFor(t, "expected MCP error metric", func() bool {
		return counterValue(t, h.registry, "framework_mcp_calls_total", map[string]string{
			"tool": "get_my_profile", "outcome": "error",
		}) == 1
	})
	if got := histogramCount(t, h.registry, "framework_mcp_call_duration_seconds", map[string]string{
		"tool": "get_my_profile", "outcome": "error",
	}); got != 1 {
		t.Fatalf("MCP duration histogram count = %d, want 1", got)
	}

	records := parseJSONLogs(t, logs.String())
	panicLog := findLog(records, func(record map[string]any) bool {
		return record["msg"] == "http request completed" && record["route"] == "/panic"
	})
	assertLogOutcome(t, panicLog, "server_error", "panic", 500)
	if panicLog["request_id"] == "" || panicLog["request_id"] != panicLog["correlation_id"] {
		t.Fatalf("panic log IDs = %v/%v, want matching request and correlation IDs", panicLog["request_id"], panicLog["correlation_id"])
	}
	if panicLog["request_id"] != panicResp.Header.Get(telemetry.RequestIDHeader) {
		t.Fatalf("panic log request ID = %v, header = %q", panicLog["request_id"], panicResp.Header.Get(telemetry.RequestIDHeader))
	}
	assertHostLogFields(t, panicLog, "http")

	denialLog := findLog(records, func(record map[string]any) bool {
		return record["msg"] == "http request completed" && record["route"] == "/v1/users/me"
	})
	assertLogOutcome(t, denialLog, "denied", "unauthenticated", 401)
	if denialLog["request_id"] != denialResp.Header.Get(telemetry.RequestIDHeader) {
		t.Fatalf("denial log request ID = %v, header = %q", denialLog["request_id"], denialResp.Header.Get(telemetry.RequestIDHeader))
	}

	mcpLog := findLog(records, func(record map[string]any) bool {
		return record["msg"] == "mcp tool call completed" && record["tool"] == "get_my_profile"
	})
	if mcpLog == nil {
		t.Fatal("missing MCP tool completion log")
	}
	if mcpLog["outcome"] != "error" || mcpLog["error_class"] != "tool_error" {
		t.Fatalf("MCP log outcome/error = %v/%v, want error/tool_error", mcpLog["outcome"], mcpLog["error_class"])
	}
	if mcpLog["request_id"] == "" || mcpLog["request_id"] != mcpLog["correlation_id"] {
		t.Fatalf("MCP log IDs = %v/%v, want matching IDs", mcpLog["request_id"], mcpLog["correlation_id"])
	}
	assertHostLogFields(t, mcpLog, "mcp")
	if findLog(records, func(record map[string]any) bool {
		return record["msg"] == "http request completed" && record["route"] == "/mcp" &&
			record["request_id"] == mcpLog["request_id"]
	}) == nil {
		t.Fatal("MCP tool log request ID does not correlate with an HTTP /mcp request log")
	}

	if got := metricFamilyPresent(t, h.registry, "framework_postgres_max_connections"); !got {
		t.Fatal("pool metrics were not registered")
	}
	if got := gaugeValue(t, h.registry, "framework_postgres_max_connections", map[string]string{"name": hostTestPoolName}); got <= 0 {
		t.Fatalf("postgres max connections = %v, want > 0", got)
	}

	rawLogs := logs.String()
	for _, secret := range []string{
		"mcp-secret-token",
		"denied-secret-token",
		"http-secret-token",
		"secret-cookie",
		"denied-cookie",
	} {
		if strings.Contains(rawLogs, secret) {
			t.Fatalf("logs leaked secret %q: %s", secret, rawLogs)
		}
	}

	metricsResp, err := client.Get("http://" + h.adminAddr + "/metrics")
	if err != nil {
		t.Fatalf("scrape admin metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("admin metrics status = %d, want %d", metricsResp.StatusCode, http.StatusOK)
	}
	for _, metric := range []string{
		"framework_http_requests_total",
		"framework_http_request_duration_seconds",
		"framework_mcp_calls_total",
		"framework_mcp_call_duration_seconds",
		"framework_postgres_max_connections",
		"framework_outbox_pending",
		"framework_outbox_oldest_pending_age_seconds",
		"framework_outbox_failed",
	} {
		if !strings.Contains(string(metricsBody), metric) {
			t.Fatalf("admin metrics missing %q", metric)
		}
	}
	if strings.Contains(string(metricsBody), "mcp-secret-token") || strings.Contains(string(metricsBody), "http-secret-token") {
		t.Fatal("metrics leaked credentials")
	}
}

func TestUnknownPathsHaveBoundedLabels(t *testing.T) {
	dsn := newTestDatabase(t)
	h, cancel, _ := startHost(t, dsn, hostOptions{Logger: hostTestLogger(&syncBuffer{})})
	defer cancel()

	client := &http.Client{Timeout: 5 * time.Second}
	for i := 0; i < 100; i++ {
		resp, err := client.Get(fmt.Sprintf("http://%s/unknown/%d?token=secret-%d", h.httpAddr, i, i))
		if err != nil {
			t.Fatalf("unknown path request %d: %v", i, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unknown path %d status = %d, want %d", i, resp.StatusCode, http.StatusNotFound)
		}
	}

	waitFor(t, "100 unmatched HTTP requests", func() bool {
		return counterValue(t, h.registry, "framework_http_requests_total", map[string]string{
			"method": "GET", "route": "unmatched", "status_class": "4xx",
		}) == 100
	})
	if got := histogramCount(t, h.registry, "framework_http_request_duration_seconds", map[string]string{
		"method": "GET", "route": "unmatched",
	}); got != 100 {
		t.Fatalf("unmatched histogram count = %d, want 100", got)
	}

	metricsResp, err := client.Get("http://" + h.adminAddr + "/metrics")
	if err != nil {
		t.Fatalf("scrape admin metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	text := string(metricsBody)
	if !strings.Contains(text, `route="unmatched"`) {
		t.Fatal("metrics output missing unmatched route label")
	}
	if strings.Contains(text, "/unknown/") || strings.Contains(text, "secret-") {
		t.Fatal("metrics labels leaked unknown URL or query data")
	}
}

func TestMetricsAbsentFromPublicIngress(t *testing.T) {
	dsn := newTestDatabase(t)
	h, cancel, _ := startHost(t, dsn, hostOptions{Logger: hostTestLogger(&syncBuffer{})})
	defer cancel()

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + h.httpAddr + "/metrics")
	if err != nil {
		t.Fatalf("public metrics request: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("public /metrics status = %d, want %d", resp.StatusCode, http.StatusNotFound)
	}
	if strings.Contains(string(body), "go_goroutines") || strings.Contains(string(body), "framework_") {
		t.Fatalf("public /metrics exposed metrics: %s", body)
	}

	adminResp, err := client.Get("http://" + h.adminAddr + "/metrics")
	if err != nil {
		t.Fatalf("admin metrics request: %v", err)
	}
	adminBody, _ := io.ReadAll(adminResp.Body)
	_ = adminResp.Body.Close()
	if adminResp.StatusCode != http.StatusOK {
		t.Fatalf("admin /metrics status = %d, want %d", adminResp.StatusCode, http.StatusOK)
	}
	if !strings.Contains(string(adminBody), "go_goroutines") {
		t.Fatal("admin /metrics missing go collector")
	}
}

func TestServingNeverMigratesAndReadinessRequiresSchema(t *testing.T) {
	dsn := newTestDatabase(t)
	h, cancel, _ := startHost(t, dsn, hostOptions{Logger: hostTestLogger(&syncBuffer{})})
	defer cancel()

	client := &http.Client{Timeout: 5 * time.Second}
	healthResp, err := client.Get("http://" + h.httpAddr + "/healthz")
	if err != nil {
		t.Fatalf("health request: %v", err)
	}
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", healthResp.StatusCode)
	}
	landingResp, err := client.Get("http://" + h.httpAddr + "/")
	if err != nil {
		t.Fatalf("landing request: %v", err)
	}
	_ = landingResp.Body.Close()
	if landingResp.StatusCode != http.StatusOK {
		t.Fatalf("landing status = %d, want 200", landingResp.StatusCode)
	}
	readyResp, err := client.Get("http://" + h.httpAddr + "/readyz")
	if err != nil {
		t.Fatalf("ready request: %v", err)
	}
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("empty DB ready status = %d, want 503", readyResp.StatusCode)
	}

	pool := openTestPool(t, dsn)
	var gooseTable, profilesTable *string
	if err := pool.QueryRow(
		context.Background(),
		"SELECT to_regclass('public.goose_db_version')::text, to_regclass('public.profiles')::text",
	).Scan(&gooseTable, &profilesTable); err != nil {
		t.Fatalf("inspect schema: %v", err)
	}
	if gooseTable != nil || profilesTable != nil {
		t.Fatalf("serving created tables: goose=%v profiles=%v", gooseTable, profilesTable)
	}

	applyMigrations(t, dsn)
	readyResp, err = client.Get("http://" + h.httpAddr + "/readyz")
	if err != nil {
		t.Fatalf("ready after migrate request: %v", err)
	}
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK {
		t.Fatalf("migrated DB ready status = %d, want 200", readyResp.StatusCode)
	}
}

func TestReadyzRejectsPartiallyMigratedSchema(t *testing.T) {
	dsn := newTestDatabase(t)
	usersSQL, err := migrations.Files.ReadFile("00001_users.sql")
	if err != nil {
		t.Fatalf("read users migration: %v", err)
	}
	pool := openTestPool(t, dsn)
	if err := postgres.Migrate(context.Background(), pool, fstest.MapFS{
		"00001_users.sql": &fstest.MapFile{Data: usersSQL},
	}); err != nil {
		t.Fatalf("apply first migration: %v", err)
	}
	h, cancel, _ := startHost(t, dsn, hostOptions{Logger: hostTestLogger(&syncBuffer{})})
	defer cancel()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + h.httpAddr + "/readyz")
	if err != nil {
		t.Fatalf("ready request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("partially migrated ready status = %d, want 503", resp.StatusCode)
	}
	healthResp, err := client.Get("http://" + h.httpAddr + "/healthz")
	if err != nil {
		t.Fatalf("health request: %v", err)
	}
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", healthResp.StatusCode)
	}
}

func TestShutdownDrainsWorkBeforeClosingPool(t *testing.T) {
	dsn := newTestDatabase(t)
	var h *host
	started := make(chan struct{})
	release := make(chan struct{})
	opts := hostOptions{
		Logger: hostTestLogger(&syncBuffer{}),
		ExtraRoutes: func(router chi.Router) {
			router.Get("/slow", func(w http.ResponseWriter, r *http.Request) {
				close(started)
				<-release
				ctx, cancel := context.WithTimeout(r.Context(), time.Second)
				defer cancel()
				if err := h.pool.Ping(ctx); err != nil {
					http.Error(w, "pool closed", http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			})
		},
	}
	var err error
	h, err = newHost(context.Background(), hostTestConfig(t, dsn), opts)
	if err != nil {
		t.Fatalf("create host: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- h.serve(ctx)
	}()

	client := &http.Client{Timeout: 5 * time.Second}
	response := make(chan *http.Response, 1)
	requestErrs := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + h.httpAddr + "/slow")
		if err != nil {
			requestErrs <- err
			return
		}
		response <- resp
	}()

	select {
	case <-started:
	case err := <-requestErrs:
		t.Fatalf("slow request: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("slow request did not start")
	}

	cancel()
	waitFor(t, "shutdown to begin", h.draining.Load)
	select {
	case err := <-serveDone:
		t.Fatalf("serve returned before in-flight request drained: %v", err)
	default:
	}

	close(release)
	select {
	case err := <-requestErrs:
		t.Fatalf("slow request: %v", err)
	case resp := <-response:
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("slow status = %d, want %d: %s", resp.StatusCode, http.StatusNoContent, body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("slow request did not complete")
	}

	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not stop after draining")
	}
	if err := h.pool.Ping(context.Background()); err == nil {
		t.Fatal("pool is still open after shutdown")
	}
}

func TestServeCommandStartsHealthAndStops(t *testing.T) {
	dsn := newTestDatabase(t)
	provider := authtest.New("test-web-client", "test-web-secret")
	t.Cleanup(provider.Close)
	env := map[string]string{
		"DATABASE_URL":             dsn,
		"HTTP_ADDR":                freeAddr(t),
		"ADMIN_ADDR":               freeAddr(t),
		"API_AUDIENCE":             hostTestAPIAudience,
		"API_ALLOWED_CLIENTS":      hostTestAPIClient,
		"MCP_ISSUER":               provider.Issuer,
		"MCP_RESOURCE":             hostTestMCPResource,
		"MCP_ALLOWED_CLIENTS":      hostTestMCPClient,
		"LOG_LEVEL":                "error",
		"AUTH_ISSUER":              provider.Issuer,
		"AUTH_CLIENT_ID":           provider.ClientID,
		"AUTH_CLIENT_SECRET":       provider.ClientSecret,
		"AUTH_REDIRECT_URL":        "http://127.0.0.1/auth/callback",
		"AUTH_LOGOUT_REDIRECT_URL": "http://127.0.0.1/",
		"AUTH_COOKIE_SECURE":       "false",
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"serve"}, func(key string) string { return env[key] })
	}()

	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Get("http://" + env["HTTP_ADDR"] + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("serve command did not become healthy: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve command: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve command did not stop")
	}
}

func startHost(t *testing.T, dsn string, opts hostOptions) (*host, context.CancelFunc, <-chan error) {
	t.Helper()
	h, err := newHost(context.Background(), hostTestConfig(t, dsn), opts)
	if err != nil {
		t.Fatalf("create host: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- h.serve(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("host did not stop")
		}
	})
	return h, cancel, done
}

type hostTestEnv struct {
	cfg      config.Config
	provider *authtest.Provider
}

func hostTestConfig(t *testing.T, dsn string) config.Config {
	t.Helper()
	return newHostTestEnv(t, dsn).cfg
}

func newHostTestEnv(t *testing.T, dsn string) hostTestEnv {
	t.Helper()
	provider := authtest.New("test-web-client", "test-web-secret")
	t.Cleanup(provider.Close)
	return hostTestEnv{
		provider: provider,
		cfg: config.Config{
			Database: postgres.Config{URL: dsn, Name: hostTestPoolName},
			HTTP:     config.HTTPConfig{Addr: "127.0.0.1:0", ShutdownTimeout: 2 * time.Second},
			Admin:    config.AdminConfig{Addr: "127.0.0.1:0"},
			API: config.APIConfig{
				Audience:       hostTestAPIAudience,
				AllowedClients: []string{hostTestAPIClient},
			},
			MCP: config.MCPConfig{
				Issuer:         provider.Issuer,
				Resource:       hostTestMCPResource,
				AllowedOrigins: []string{"https://chatgpt.com"},
				AllowedClients: []string{hostTestMCPClient},
			},
			Auth: config.AuthConfig{
				Issuer:                 provider.Issuer,
				ClientID:               provider.ClientID,
				ClientSecret:           provider.ClientSecret,
				RedirectURL:            "http://127.0.0.1/auth/callback",
				LogoutRedirectURL:      "http://127.0.0.1/",
				Scopes:                 []string{"openid", "profile"},
				SessionTTL:             time.Hour,
				CookieSecure:           false,
				SessionCleanupInterval: time.Minute,
				HTTPTimeout:            2 * time.Second,
			},
			Log: telemetry.LoggerConfig{
				Level:       slog.LevelDebug,
				JSON:        true,
				Service:     hostTestServiceName,
				Version:     hostTestVersion,
				Environment: hostTestEnvironment,
			},
		},
	}
}

func hostTestLogger(buf *syncBuffer) *slog.Logger {
	return telemetry.NewLogger(telemetry.LoggerConfig{
		Level:       slog.LevelDebug,
		JSON:        true,
		Service:     hostTestServiceName,
		Version:     hostTestVersion,
		Environment: hostTestEnvironment,
		Output:      buf,
	})
}

func connectHostMCP(t *testing.T, httpAddr, token string) *mcp.ClientSession {
	t.Helper()
	transport := &mcp.StreamableClientTransport{
		Endpoint: "http://" + httpAddr + "/mcp",
		HTTPClient: &http.Client{
			Transport: bearerRoundTripper{base: http.DefaultTransport, token: token},
			Timeout:   5 * time.Second,
		},
		DisableStandaloneSSE: true,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "host-test-client", Version: "0.0.1"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		t.Fatalf("connect MCP client: %v", err)
	}
	return session
}

type bearerRoundTripper struct {
	base  http.RoundTripper
	token string
}

func (t bearerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+t.token)
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

func applyMigrations(t *testing.T, dsn string) {
	t.Helper()
	pool := openTestPool(t, dsn)
	if err := migrations.Up(context.Background(), pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
}

type syncBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func parseJSONLogs(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func findLog(records []map[string]any, match func(map[string]any) bool) map[string]any {
	for _, record := range records {
		if match(record) {
			return record
		}
	}
	return nil
}

func assertLogOutcome(t *testing.T, record map[string]any, outcome, errorClass string, status int) {
	t.Helper()
	if record == nil {
		t.Fatal("missing HTTP completion log")
	}
	if record["outcome"] != outcome || record["error_class"] != errorClass {
		t.Fatalf("log outcome/error = %v/%v, want %s/%s", record["outcome"], record["error_class"], outcome, errorClass)
	}
	if statusValue, ok := record["status"].(float64); !ok || int(statusValue) != status {
		t.Fatalf("log status = %v, want %d", record["status"], status)
	}
	if _, ok := record["duration_ms"].(float64); !ok {
		t.Fatalf("log duration_ms = %v, want number", record["duration_ms"])
	}
}

func assertHostLogFields(t *testing.T, record map[string]any, app string) {
	t.Helper()
	if record == nil {
		t.Fatal("missing log record")
	}
	if record["service"] != hostTestServiceName ||
		record["version"] != hostTestVersion ||
		record["environment"] != hostTestEnvironment ||
		record["app"] != app {
		t.Fatalf("host log fields = service:%v version:%v environment:%v app:%v", record["service"], record["version"], record["environment"], record["app"])
	}
}

func waitFor(t *testing.T, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func counterValue(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metricHasLabels(metric, labels) && metric.GetCounter() != nil {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func gaugeValue(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metricHasLabels(metric, labels) && metric.GetGauge() != nil {
				return metric.GetGauge().GetValue()
			}
		}
	}
	return 0
}

func histogramCount(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) uint64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metricHasLabels(metric, labels) && metric.GetHistogram() != nil {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

func metricFamilyPresent(t *testing.T, registry *prometheus.Registry, name string) bool {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() == name {
			return true
		}
	}
	return false
}

func metricHasLabels(metric *dto.Metric, labels map[string]string) bool {
	if len(labels) == 0 {
		return true
	}
	found := make(map[string]string, len(metric.GetLabel()))
	for _, pair := range metric.GetLabel() {
		found[pair.GetName()] = pair.GetValue()
	}
	for name, want := range labels {
		if found[name] != want {
			return false
		}
	}
	return true
}

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find free address: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	return addr
}

func TestHostCleansExpiredSessions(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	cfg := hostTestConfig(t, dsn)
	cfg.Auth.SessionCleanupInterval = 20 * time.Millisecond
	h, err := newHost(context.Background(), cfg, hostOptions{
		Logger: hostTestLogger(&syncBuffer{}),
	})
	if err != nil {
		t.Fatalf("create host: %v", err)
	}
	now := time.Now()
	if _, err := h.pool.Exec(
		context.Background(),
		"INSERT INTO sessions (token, data, expiry) VALUES ($1, $2, $3), ($4, $5, $6)",
		"expired", []byte("expired"), now.Add(-time.Minute),
		"active", []byte("active"), now.Add(time.Hour),
	); err != nil {
		t.Fatalf("seed sessions: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- h.serve(ctx)
	}()
	stopped := false
	t.Cleanup(func() {
		cancel()
		if stopped {
			return
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("host did not stop")
		}
	})

	waitFor(t, "expired session cleanup", func() bool {
		var expired int
		err := h.pool.QueryRow(context.Background(), "SELECT count(*) FROM sessions WHERE token = 'expired'").Scan(&expired)
		return err == nil && expired == 0
	})
	var active int
	if err := h.pool.QueryRow(context.Background(), "SELECT count(*) FROM sessions WHERE token = 'active'").Scan(&active); err != nil {
		t.Fatalf("count active sessions: %v", err)
	}
	if active != 1 {
		t.Fatalf("active sessions = %d, want 1", active)
	}
	cancel()
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("host did not stop")
	}
}

func TestHostSchedulesOutboxRelayAndStops(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	env := newHostTestEnv(t, dsn)
	cfg := env.cfg
	cfg.Outbox.RelayInterval = 10 * time.Millisecond
	cfg.Outbox.PublishTimeout = time.Second

	published := make(chan outbox.Envelope, 1)
	h, err := newHost(context.Background(), cfg, hostOptions{
		Logger: hostTestLogger(&syncBuffer{}),
		OutboxPublisher: func(_ context.Context, envelope outbox.Envelope) error {
			published <- envelope
			return nil
		},
	})
	if err != nil {
		t.Fatalf("create host: %v", err)
	}
	envelope, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": hostTestUserID},
		time.Now().UTC(),
		"host-outbox-req",
	)
	if err != nil {
		t.Fatalf("create outbox envelope: %v", err)
	}
	if err := pgx.BeginFunc(context.Background(), h.pool, func(tx pgx.Tx) error {
		return outbox.Insert(context.Background(), tx, cfg.Outbox, envelope)
	}); err != nil {
		t.Fatalf("insert outbox event: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- h.serve(ctx)
	}()
	stopped := false
	t.Cleanup(func() {
		cancel()
		if stopped {
			return
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("host did not stop")
		}
	})

	select {
	case got := <-published:
		if got.ID != envelope.ID || got.CorrelationID != "host-outbox-req" {
			t.Fatalf("published envelope = %+v, want id=%q correlation=host-outbox-req", got, envelope.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("scheduled outbox relay did not publish event")
	}
	waitFor(t, "outbox event sent", func() bool {
		var status string
		err := h.pool.QueryRow(
			context.Background(),
			"SELECT status::text FROM outbox_events WHERE id = $1::uuid",
			envelope.ID,
		).Scan(&status)
		return err == nil && status == "sent"
	})
	waitFor(t, "outbox publish metric", func() bool {
		return counterValue(t, h.registry, "framework_outbox_publish_total", map[string]string{
			"event_type": "users.deleted.v1", "outcome": "sent",
		}) == 1
	})
	cancel()
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("host did not stop")
	}
}

func hostTestRabbitURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("FRAMEWORK_TEST_RABBIT_URL")
	if url == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_RABBIT") == "1" {
			t.Fatal("FRAMEWORK_TEST_RABBIT_URL is required when FRAMEWORK_REQUIRE_RABBIT=1")
		}
		t.Skip("FRAMEWORK_TEST_RABBIT_URL is not set; run make test-rabbit")
	}
	return url
}

func TestHostPublishesOutboxThroughRabbitToProgressConsumer(t *testing.T) {
	rabbitURL := hostTestRabbitURL(t)
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	pool := openTestPool(t, dsn)
	progressApp, err := progress.New(pool, progress.Config{})
	if err != nil {
		t.Fatalf("create progress app: %v", err)
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	exchange := "host.test." + suffix
	queue := "host.progress." + suffix

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	consumer, err := rabbit.NewConsumer(consumerCtx, rabbit.ConsumerConfig{
		Config:         rabbit.Config{URL: rabbitURL, Exchange: exchange},
		Queue:          queue,
		RoutingKeys:    []string{events.UserDeletedV1Type},
		MaxAttempts:    3,
		RetryDelay:     20 * time.Millisecond,
		HandlerTimeout: 2 * time.Second,
	}, progressApp.HandleUserDeleted)
	if err != nil {
		cancelConsumer()
		t.Fatalf("create progress consumer: %v", err)
	}
	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- consumer.Run(consumerCtx)
	}()
	t.Cleanup(func() {
		cancelConsumer()
		select {
		case err := <-consumerDone:
			if err != nil {
				t.Errorf("consumer run: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("consumer did not stop")
		}
	})

	cfg := hostTestConfig(t, dsn)
	cfg.Rabbit = config.RabbitConfig{
		URL:      rabbitURL,
		Exchange: exchange,
		ExpectedBindings: []rabbit.Binding{{
			Queue:       queue,
			RoutingKeys: []string{events.UserDeletedV1Type},
		}},
	}
	cfg.Outbox.RelayInterval = 10 * time.Millisecond
	h, err := newHost(context.Background(), cfg, hostOptions{
		Logger: hostTestLogger(&syncBuffer{}),
	})
	if err != nil {
		t.Fatalf("create host: %v", err)
	}
	if _, err := h.pool.Exec(
		context.Background(),
		"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 42)",
		hostTestUserID,
	); err != nil {
		t.Fatalf("seed progress: %v", err)
	}
	envelope, err := outbox.NewEnvelope(
		events.UserDeletedV1Type,
		events.UserDeletedV1{UserID: hostTestUserID},
		time.Now().UTC(),
		"host-rabbit-req",
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if err := pgx.BeginFunc(context.Background(), h.pool, func(tx pgx.Tx) error {
		return outbox.Insert(context.Background(), tx, cfg.Outbox, envelope)
	}); err != nil {
		t.Fatalf("insert outbox event: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- h.serve(ctx)
	}()
	stopped := false
	t.Cleanup(func() {
		cancel()
		if stopped {
			return
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("host did not stop")
		}
	})

	waitFor(t, "progress deleted through host Rabbit publisher", func() bool {
		var count int
		err := h.pool.QueryRow(
			context.Background(),
			"SELECT count(*) FROM progress WHERE user_id = $1::uuid",
			hostTestUserID,
		).Scan(&count)
		return err == nil && count == 0
	})
	waitFor(t, "Rabbit publish confirm metric", func() bool {
		return counterValue(t, h.registry, "framework_rabbit_publish_total", map[string]string{
			"exchange": exchange, "outcome": "confirmed",
		}) == 1
	})
	cancel()
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("host did not stop")
	}
}

func TestHostStartsAndStopsWhileRabbitIsUnavailable(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve unavailable Rabbit port: %v", err)
	}
	unavailableAddr := listener.Addr().String()
	_ = listener.Close()
	cfg := hostTestConfig(t, dsn)
	cfg.Rabbit.URL = "amqp://guest:guest@" + unavailableAddr + "/"
	cfg.Rabbit.Exchange = "host.unavailable.events"
	cfg.Outbox.RelayInterval = 10 * time.Millisecond
	cfg.Outbox.BaseBackoff = 5 * time.Millisecond
	cfg.Outbox.MaxBackoff = 20 * time.Millisecond
	h, err := newHost(context.Background(), cfg, hostOptions{Logger: hostTestLogger(&syncBuffer{})})
	if err != nil {
		t.Fatalf("newHost should start while RabbitMQ is unavailable: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.serve(ctx) }()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp, err := client.Get("http://" + h.httpAddr + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("host health endpoint did not start while RabbitMQ was unavailable: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("host shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("host did not stop within bounded shutdown while RabbitMQ was unavailable")
	}
}
