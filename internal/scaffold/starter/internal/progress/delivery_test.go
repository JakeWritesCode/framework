package progress

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/JakeWritesCode/framework/apptest"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/events"
	"github.com/JakeWritesCode/framework/outbox"
	"github.com/JakeWritesCode/framework/rabbit"
	"github.com/JakeWritesCode/framework/telemetry"
)

func progressRabbitURL(t *testing.T) string {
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

func progressUniqueName(prefix string) string {
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return prefix + "-" + hex.EncodeToString(raw[:])
}

func TestDeleteWhileBrokerDownRedeliversAndOnlyRemovesThatProgress(t *testing.T) {
	rabbitURL := progressRabbitURL(t)
	exchange := progressUniqueName("progress.ex")
	queue := progressUniqueName("progress.users.deleted")
	ctx := context.Background()

	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		app, err := New(db.Pool, Config{})
		if err != nil {
			t.Fatalf("new progress app: %v", err)
		}
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		outboxMetrics, err := telemetry.NewOutboxMetrics(registry)
		if err != nil {
			t.Fatalf("new outbox metrics: %v", err)
		}
		relayConfig, err := outbox.Normalize(outbox.Config{
			Mode:           outbox.ModePending,
			RelayInterval:  time.Second,
			PublishTimeout: 2 * time.Second,
			BaseBackoff:    100 * time.Millisecond,
			MaxBackoff:     time.Second,
			MaxAttempts:    5,
		})
		if err != nil {
			t.Fatalf("normalize outbox config: %v", err)
		}
		relay, err := outbox.NewRelay(db.Pool, relayConfig, nil, outboxMetrics)
		if err != nil {
			t.Fatalf("new relay: %v", err)
		}

		consumer, err := rabbit.NewConsumer(ctx, rabbit.ConsumerConfig{
			Config:         rabbit.Config{URL: rabbitURL, Exchange: exchange},
			Queue:          queue,
			RoutingKeys:    []string{events.UserDeletedV1Type},
			MaxAttempts:    3,
			RetryDelay:     20 * time.Millisecond,
			HandlerTimeout: 2 * time.Second,
		}, app.HandleUserDeleted)
		if err != nil {
			t.Fatalf("new consumer: %v", err)
		}
		consumerCtx, cancelConsumer := context.WithCancel(ctx)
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
				t.Errorf("consumer did not stop")
			}
		})

		publisher, err := rabbit.NewPublisher(ctx, rabbit.PublisherConfig{
			Config:         rabbit.Config{URL: rabbitURL, Exchange: exchange},
			ExpectedQueues: []string{queue},
		})
		if err != nil {
			t.Fatalf("new publisher: %v", err)
		}
		t.Cleanup(func() {
			_ = publisher.Close()
		})

		userA := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
		userB := "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
		if _, err := db.Pool.Exec(
			ctx,
			"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 10), ($2::uuid, 20)",
			userA,
			userB,
		); err != nil {
			t.Fatalf("seed progress: %v", err)
		}
		envelope, err := outbox.NewEnvelope(
			events.UserDeletedV1Type,
			events.UserDeletedV1{UserID: userA},
			time.Now().Add(-time.Minute).UTC(),
			"delete-outage-req",
		)
		if err != nil {
			t.Fatalf("new outbox envelope: %v", err)
		}
		if err := pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
			return outbox.Insert(ctx, tx, relayConfig, envelope)
		}); err != nil {
			t.Fatalf("insert outbox event: %v", err)
		}

		var brokerDown atomic.Bool
		brokerDown.Store(true)
		publish := func(publishCtx context.Context, event outbox.Envelope) error {
			if brokerDown.Load() {
				return errors.New("simulated RabbitMQ outage")
			}
			return publisher.Publish(publishCtx, event)
		}

		failed, err := relay.Pass(ctx, publish)
		if err != nil {
			t.Fatalf("offline relay pass: %v", err)
		}
		if failed.Retried != 1 || failed.Sent != 0 {
			t.Fatalf("offline pass result = %+v, want Retried=1 Sent=0", failed)
		}
		var status string
		var attempts int
		if err := db.Pool.QueryRow(
			ctx,
			"SELECT status::text, attempts FROM outbox_events WHERE id = $1::uuid",
			envelope.ID,
		).Scan(&status, &attempts); err != nil {
			t.Fatalf("read pending outbox row: %v", err)
		}
		if status != "pending" || attempts != 1 {
			t.Fatalf("outbox row while broker down status=%q attempts=%d", status, attempts)
		}
		if got := outboxGauge(t, registry, "framework_outbox_pending"); got != 1 {
			t.Fatalf("pending gauge while broker down = %v, want 1", got)
		}
		if got := outboxGauge(t, registry, "framework_outbox_oldest_pending_age_seconds"); got < 50 {
			t.Fatalf("oldest pending age = %v, want >= 50", got)
		}
		var progressA, progressB int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userA).Scan(&progressA); err != nil {
			t.Fatalf("count user A progress: %v", err)
		}
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userB).Scan(&progressB); err != nil {
			t.Fatalf("count user B progress: %v", err)
		}
		if progressA != 1 || progressB != 1 {
			t.Fatalf("progress before recovery = A:%d B:%d, want 1 and 1", progressA, progressB)
		}

		if _, err := db.Pool.Exec(
			ctx,
			"UPDATE outbox_events SET available_at = now() - interval '1 minute' WHERE id = $1::uuid",
			envelope.ID,
		); err != nil {
			t.Fatalf("make outbox event due: %v", err)
		}
		brokerDown.Store(false)
		restarted, err := outbox.NewRelay(db.Pool, relayConfig, nil, outboxMetrics)
		if err != nil {
			t.Fatalf("restart relay: %v", err)
		}
		recovered, err := restarted.Pass(ctx, publisher.Publish)
		if err != nil {
			t.Fatalf("recovery relay pass: %v", err)
		}
		if recovered.Sent != 1 {
			t.Fatalf("recovery pass result = %+v, want Sent=1", recovered)
		}
		waitForProgress(t, "user A progress deleted", func() bool {
			var count int
			err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userA).Scan(&count)
			return err == nil && count == 0
		})
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userB).Scan(&progressB); err != nil {
			t.Fatalf("count user B progress after recovery: %v", err)
		}
		if progressB != 1 {
			t.Fatalf("user B progress rows = %d, want 1", progressB)
		}
		if err := db.Pool.QueryRow(
			ctx,
			"SELECT status::text FROM outbox_events WHERE id = $1::uuid",
			envelope.ID,
		).Scan(&status); err != nil {
			t.Fatalf("read sent outbox row: %v", err)
		}
		if status != "sent" {
			t.Fatalf("outbox status after recovery = %q, want sent", status)
		}
	})
}

func TestProgressConsumerRetriesFailedDatabaseTransaction(t *testing.T) {
	rabbitURL := progressRabbitURL(t)
	exchange := progressUniqueName("progress.ex")
	queue := progressUniqueName("progress.retry")
	ctx := context.Background()

	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		app, err := New(db.Pool, Config{})
		if err != nil {
			t.Fatalf("new progress app: %v", err)
		}
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		rabbitMetrics, err := telemetry.NewRabbitMetrics(registry)
		if err != nil {
			t.Fatalf("new rabbit metrics: %v", err)
		}
		userID := "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
		if _, err := db.Pool.Exec(
			ctx,
			"INSERT INTO progress (user_id, completed) VALUES ($1::uuid, 30)",
			userID,
		); err != nil {
			t.Fatalf("seed progress: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, "CREATE SEQUENCE progress_fail_seq"); err != nil {
			t.Fatalf("create failure sequence: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, `CREATE FUNCTION fail_first_progress_delete() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF nextval('progress_fail_seq') = 1 THEN
					RAISE EXCEPTION 'simulated consumer transaction failure';
				END IF;
				RETURN OLD;
			END $$`); err != nil {
			t.Fatalf("create failure trigger function: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, `CREATE TRIGGER fail_first_progress_delete
			BEFORE DELETE ON progress FOR EACH ROW EXECUTE FUNCTION fail_first_progress_delete()`); err != nil {
			t.Fatalf("create failure trigger: %v", err)
		}

		consumer, err := rabbit.NewConsumer(ctx, rabbit.ConsumerConfig{
			Config:         rabbit.Config{URL: rabbitURL, Exchange: exchange},
			Queue:          queue,
			RoutingKeys:    []string{events.UserDeletedV1Type},
			MaxAttempts:    3,
			RetryDelay:     20 * time.Millisecond,
			HandlerTimeout: 2 * time.Second,
			Metrics:        rabbitMetrics,
		}, app.HandleUserDeleted)
		if err != nil {
			t.Fatalf("new consumer: %v", err)
		}
		consumerCtx, cancelConsumer := context.WithCancel(ctx)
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
				t.Errorf("consumer did not stop")
			}
		})
		publisher, err := rabbit.NewPublisher(ctx, rabbit.PublisherConfig{
			Config:         rabbit.Config{URL: rabbitURL, Exchange: exchange},
			ExpectedQueues: []string{queue},
		})
		if err != nil {
			t.Fatalf("new publisher: %v", err)
		}
		t.Cleanup(func() {
			_ = publisher.Close()
		})
		envelope, err := outbox.NewEnvelope(
			events.UserDeletedV1Type,
			events.UserDeletedV1{UserID: userID},
			time.Now().UTC(),
			"retry-progress-req",
		)
		if err != nil {
			t.Fatalf("new envelope: %v", err)
		}
		if err := publisher.Publish(ctx, envelope); err != nil {
			t.Fatalf("publish deletion event: %v", err)
		}
		waitForProgress(t, "progress deleted after transaction retry", func() bool {
			var count int
			err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM progress WHERE user_id = $1::uuid", userID).Scan(&count)
			return err == nil && count == 0
		})
		var attempts int64
		if err := db.Pool.QueryRow(ctx, "SELECT last_value FROM progress_fail_seq").Scan(&attempts); err != nil {
			t.Fatalf("read failure sequence: %v", err)
		}
		if attempts < 2 {
			t.Fatalf("delete transaction attempts = %d, want at least 2", attempts)
		}
		waitForProgress(t, "consumer ack metric", func() bool {
			return rabbitCounter(t, registry, "framework_rabbit_consume_total", map[string]string{
				"queue": queue, "outcome": "ack",
			}) == 1
		})
		if got := rabbitCounter(t, registry, "framework_rabbit_consume_total", map[string]string{
			"queue": queue, "outcome": "retry",
		}); got != 1 {
			t.Fatalf("retry consume metric = %v, want 1", got)
		}
	})
}

func waitForProgress(t *testing.T, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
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

func outboxGauge(t *testing.T, registry *prometheus.Registry, name string) float64 {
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
			if metric.GetGauge() != nil {
				return metric.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("gauge %s not found", name)
	return 0
}

func rabbitCounter(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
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
			found := make(map[string]string, len(metric.GetLabel()))
			for _, pair := range metric.GetLabel() {
				found[pair.GetName()] = pair.GetValue()
			}
			match := true
			for key, want := range labels {
				if found[key] != want {
					match = false
					break
				}
			}
			if match && metric.GetCounter() != nil {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}
