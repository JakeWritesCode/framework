package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/internal/scaffold/starter/internal/users/events"
	"example.com/you/framework/outbox"
	"example.com/you/framework/postgres"
	"example.com/you/framework/rabbit"
	"github.com/jackc/pgx/v5"
)

func TestProgressCommandExposesConsumeMetrics(t *testing.T) {
	databaseDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	rabbitURL := os.Getenv("FRAMEWORK_TEST_RABBIT_URL")
	if rabbitURL == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_RABBIT") == "1" {
			t.Fatal("FRAMEWORK_TEST_RABBIT_URL is required when FRAMEWORK_REQUIRE_RABBIT=1")
		}
		t.Skip("progress command test requires RabbitMQ; run make test-rabbit")
	}
	if databaseDSN == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_POSTGRES") == "1" {
			t.Fatal("FRAMEWORK_TEST_DATABASE_URL is required when FRAMEWORK_REQUIRE_POSTGRES=1")
		}
		t.Skip("progress command test requires Postgres; run make test-rabbit")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	parsed, err := url.Parse(databaseDSN)
	if err != nil {
		t.Fatalf("parse database URL: %v", err)
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	databaseName := "progress_cmd_" + hex.EncodeToString(suffix[:])
	admin, err := pgx.Connect(ctx, databaseDSN)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		t.Fatalf("create progress database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(),
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
			databaseName)
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{databaseName}.Sanitize())
	})
	testURL := *parsed
	testURL.Path = "/" + databaseName
	testDSN := testURL.String()
	pool, err := postgres.Open(ctx, postgres.Config{URL: testDSN})
	if err != nil {
		t.Fatalf("open progress database: %v", err)
	}
	defer pool.Close()
	if err := migrations.Up(ctx, pool); err != nil {
		t.Fatalf("migrate progress database: %v", err)
	}
	userID := "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
	if _, err := pool.Exec(ctx, "INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 1)", userID); err != nil {
		t.Fatalf("seed progress row: %v", err)
	}
	if _, err := pool.Exec(ctx, "CREATE SEQUENCE progress_fail_seq"); err != nil {
		t.Fatalf("create failure sequence: %v", err)
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION fail_first_progress_delete() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('progress_fail_seq') = 1 THEN
				RAISE EXCEPTION 'simulated first delivery failure';
			END IF;
			RETURN OLD;
		END $$`); err != nil {
		t.Fatalf("create failure function: %v", err)
	}
	if _, err := pool.Exec(ctx, `CREATE TRIGGER fail_first_progress_delete
		BEFORE DELETE ON progress FOR EACH ROW EXECUTE FUNCTION fail_first_progress_delete()`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	portListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve metrics port: %v", err)
	}
	metricsAddr := portListener.Addr().String()
	_ = portListener.Close()
	binary := t.TempDir() + "/progress"
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, ".")
	build.Dir = "."
	build.Env = append(os.Environ(), "GOWORK=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build progress command: %v\n%s", err, out)
	}
	exchange := "progress.cmd." + hex.EncodeToString(suffix[:])
	queue := "progress.cmd.q." + hex.EncodeToString(suffix[:])
	var logs bytes.Buffer
	command := exec.Command(binary)
	command.Env = append(os.Environ(),
		"DATABASE_URL="+testDSN,
		"RABBIT_URL="+rabbitURL,
		"RABBIT_EXCHANGE="+exchange,
		"PROGRESS_QUEUE="+queue,
		"PROGRESS_ADMIN_ADDR="+metricsAddr,
		"SERVICE_NAME=progress-test",
		"ENVIRONMENT=test",
	)
	command.Stdout = &logs
	command.Stderr = &logs
	if err := command.Start(); err != nil {
		t.Fatalf("start progress command: %v", err)
	}
	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = command.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		select {
		case <-exited:
		default:
			_ = command.Process.Kill()
			<-exited
		}
	})

	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get("http://" + metricsAddr + "/metrics")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("progress metrics endpoint did not become ready:\n%s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Wait for the consumer topology to exist before publishing.
	deadline = time.Now().Add(10 * time.Second)
	for {
		publisher, err := rabbit.NewPublisher(ctx, rabbit.PublisherConfig{
			Config: rabbit.Config{URL: rabbitURL, Exchange: exchange},
			ExpectedBindings: []rabbit.Binding{{
				Queue:       queue,
				RoutingKeys: []string{events.UserDeletedV1Type},
			}},
		})
		if err == nil {
			envelope, envelopeErr := outbox.NewEnvelope(
				events.UserDeletedV1Type,
				events.UserDeletedV1{UserID: userID},
				time.Now().UTC(),
				"progress-cmd-req",
			)
			if envelopeErr != nil {
				t.Fatalf("new envelope: %v", envelopeErr)
			}
			publishErr := publisher.Publish(ctx, envelope)
			_ = publisher.Close()
			if publishErr == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("progress consumer topology did not become ready:\n%s", logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	deadline = time.Now().Add(10 * time.Second)
	lastMetrics := ""
	for {
		resp, err := http.Get("http://" + metricsAddr + "/metrics")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			lastMetrics = string(body)
			if metricPresent(lastMetrics, "framework_rabbit_consume_total", queue, "retry") &&
				metricPresent(lastMetrics, "framework_rabbit_consume_total", queue, "ack") {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("consume metrics missing retry/ack outcomes:\n%s\nlogs:\n%s", lastMetrics, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	var remaining int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userID).Scan(&remaining); err != nil {
		t.Fatalf("count progress rows: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("progress rows after retry/ack = %d, want 0", remaining)
	}

	if err := command.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal progress command: %v", err)
	}
	select {
	case <-exited:
		if waitErr != nil {
			t.Fatalf("progress command shutdown: %v\n%s", waitErr, logs.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("progress command did not stop in time:\n%s", logs.String())
	}
}

func metricPresent(body, metric, queue, outcome string) bool {
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, metric+"{") {
			continue
		}
		if strings.Contains(line, fmt.Sprintf(`queue="%s"`, queue)) && strings.Contains(line, fmt.Sprintf(`outcome="%s"`, outcome)) {
			return true
		}
	}
	return false
}
