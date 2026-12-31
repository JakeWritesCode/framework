package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/config"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/events"
	"github.com/JakeWritesCode/framework/outbox"
	"github.com/JakeWritesCode/framework/postgres"
	"github.com/JakeWritesCode/framework/rabbit"
	"github.com/JakeWritesCode/framework/telemetry"
)

func TestWorkerIdleHealthyWithoutOIDCSettings(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)

	cfg, err := config.LoadWorker(func(key string) string {
		switch key {
		case "DATABASE_URL":
			return dsn
		case "AUTH_SESSION_TTL", "AUTH_HTTP_TIMEOUT", "AUTH_COOKIE_SECURE":
			return "not-a-valid-server-setting"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("LoadWorker error = %v", err)
	}
	if cfg.Log.Role != "worker" {
		t.Fatalf("worker log role = %q, want worker", cfg.Log.Role)
	}
	if cfg.Database.MaxConns != 4 {
		t.Fatalf("worker default max conns = %d, want 4", cfg.Database.MaxConns)
	}
	if cfg.Rabbit.URL != "" {
		t.Fatalf("worker Rabbit URL = %q, want empty", cfg.Rabbit.URL)
	}

	var logs syncBuffer
	logger := workerTestLogger(&logs)
	w, err := newWorker(context.Background(), cfg, workerOptions{Logger: logger})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	if len(w.subscriptions) != 1 {
		t.Fatalf("worker subscriptions = %d, want exactly 1", len(w.subscriptions))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- w.run(ctx)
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
				t.Errorf("worker run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	})

	client := &http.Client{Timeout: 3 * time.Second}
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := client.Get("http://" + w.adminAddr + path)
		if err != nil {
			t.Fatalf("worker %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("worker %s status = %d, body = %s", path, resp.StatusCode, body)
		}
	}
	metricsResp, err := client.Get("http://" + w.adminAddr + "/metrics")
	if err != nil {
		t.Fatalf("worker metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	text := string(metricsBody)
	for _, metric := range []string{"go_goroutines", "framework_postgres_max_connections"} {
		if !strings.Contains(text, metric) {
			t.Fatalf("worker metrics missing %q", metric)
		}
	}
	for _, apiMetric := range []string{"framework_http_requests_total", "framework_outbox_publish_total"} {
		if strings.Contains(text, apiMetric) {
			t.Fatalf("worker metrics unexpectedly include API metric %q", apiMetric)
		}
	}

	waitFor(t, "worker starting log", func() bool {
		records := parseJSONLogs(t, logs.String())
		return findLog(records, func(record map[string]any) bool {
			return record["msg"] == "worker starting" &&
				record["role"] == "worker" &&
				record["subscriptions"] == float64(1)
		}) != nil
	})

	cancel()
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatalf("worker run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
}

func TestWorkerDurablyConsumesProgressAfterRestart(t *testing.T) {
	rabbitURL := hostTestRabbitURL(t)
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	suffix := time.Now().Format("150405.000000000")
	exchange := "worker.test." + suffix
	queue := "worker.progress." + suffix

	workerConfig := func() config.WorkerConfig {
		return config.WorkerConfig{
			Database: postgres.Config{URL: dsn},
			Admin:    config.AdminConfig{Addr: "127.0.0.1:0"},
			Rabbit: config.RabbitConfig{
				URL:      rabbitURL,
				Exchange: exchange,
			},
			ProgressQueue:   queue,
			ShutdownTimeout: 5 * time.Second,
			Log:             telemetryWorkerLog(),
		}
	}

	var firstLogs syncBuffer
	first, err := newWorker(context.Background(), workerConfig(), workerOptions{
		Logger: workerTestLogger(&firstLogs),
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	if len(first.subscriptions) != 1 || first.subscriptions[0].Queue != queue {
		t.Fatalf("worker subscriptions = %+v, want queue %q", first.subscriptions, queue)
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.run(firstCtx) }()
	waitFor(t, "first worker listener bound", func() bool {
		records := parseJSONLogs(t, firstLogs.String())
		return findLog(records, func(record map[string]any) bool {
			return record["msg"] == "worker listener started" && record["queue"] == queue
		}) != nil
	})
	cancelFirst()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first worker stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first worker did not stop")
	}

	pool := openTestPool(t, dsn)
	userID := hostTestUserID
	if _, err := pool.Exec(context.Background(),
		"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 7)", userID,
	); err != nil {
		t.Fatalf("seed progress: %v", err)
	}
	publisher, err := rabbit.NewPublisher(context.Background(), rabbit.PublisherConfig{
		Config: rabbit.Config{URL: rabbitURL, Exchange: exchange},
		ExpectedBindings: []rabbit.Binding{{
			Queue:       queue,
			RoutingKeys: []string{events.UserDeletedV1Type},
		}},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	envelope, err := outbox.NewEnvelope(
		events.UserDeletedV1Type,
		events.UserDeletedV1{UserID: userID},
		time.Now().UTC(),
		"worker-restart-req",
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), envelope); err != nil {
		t.Fatalf("publish while worker stopped: %v", err)
	}
	_ = publisher.Close()

	if count := progressCount(t, pool, userID); count != 1 {
		t.Fatalf("progress rows while worker stopped = %d, want 1", count)
	}

	var secondLogs syncBuffer
	second, err := newWorker(context.Background(), workerConfig(), workerOptions{
		Logger: workerTestLogger(&secondLogs),
	})
	if err != nil {
		t.Fatalf("restart worker: %v", err)
	}
	secondCtx, cancelSecond := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.run(secondCtx) }()
	secondStopped := false
	t.Cleanup(func() {
		if secondStopped {
			return
		}
		cancelSecond()
		select {
		case err := <-secondDone:
			if err != nil {
				t.Errorf("second worker run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("second worker did not stop")
		}
	})
	waitFor(t, "progress removed after worker restart", func() bool {
		return progressCount(t, pool, userID) == 0
	})
	waitFor(t, "worker consume log", func() bool {
		records := parseJSONLogs(t, secondLogs.String())
		return findLog(records, func(record map[string]any) bool {
			return record["msg"] == "rabbit message delivery completed" &&
				record["role"] == "worker" &&
				record["app"] == "progress" &&
				record["correlation_id"] == "worker-restart-req" &&
				record["outcome"] == "ok"
		}) != nil
	})
	cancelSecond()
	select {
	case err := <-secondDone:
		secondStopped = true
		if err != nil {
			t.Fatalf("second worker stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second worker did not stop")
	}
}

func progressCount(t *testing.T, pool interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, userID string,
) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(
		context.Background(),
		"SELECT count(*) FROM progress WHERE user_id = $1::uuid",
		userID,
	).Scan(&count); err != nil {
		t.Fatalf("count progress: %v", err)
	}
	return count
}

func telemetryWorkerLog() telemetry.LoggerConfig {
	return telemetry.LoggerConfig{
		Level:       slog.LevelDebug,
		JSON:        true,
		Service:     hostTestServiceName,
		Version:     hostTestVersion,
		Environment: hostTestEnvironment,
		Role:        "worker",
	}
}

func workerTestLogger(buf *syncBuffer) *slog.Logger {
	cfg := telemetryWorkerLog()
	cfg.Output = buf
	return telemetry.NewLogger(cfg)
}

func TestWorkerFailedStartReleasesAdminListener(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	cfg := config.WorkerConfig{
		Database: postgres.Config{URL: dsn},
		Admin:    config.AdminConfig{Addr: "127.0.0.1:0"},
		Log:      telemetryWorkerLog(),
	}
	w, err := newWorker(context.Background(), cfg, workerOptions{Logger: workerTestLogger(&syncBuffer{})})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	w.pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.run(ctx); err == nil {
		t.Fatal("worker run unexpectedly succeeded with a closed pool")
	}
	listener, err := net.Listen("tcp", w.adminAddr)
	if err != nil {
		t.Fatalf("admin address %s remained bound after failed start: %v", w.adminAddr, err)
	}
	_ = listener.Close()
}
