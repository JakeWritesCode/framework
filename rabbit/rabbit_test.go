package rabbit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"example.com/you/framework/apptest"
	"example.com/you/framework/outbox"
)

func testRabbitURL(t *testing.T) string {
	t.Helper()
	url := getenv("FRAMEWORK_TEST_RABBIT_URL")
	if url == "" {
		if getenv("FRAMEWORK_REQUIRE_RABBIT") == "1" {
			t.Fatal("FRAMEWORK_TEST_RABBIT_URL is required when FRAMEWORK_REQUIRE_RABBIT=1")
		}
		t.Skip("FRAMEWORK_TEST_RABBIT_URL is not set; run make test-rabbit")
	}
	return url
}

func getenv(key string) string {
	return os.Getenv(key)
}

func uniqueName(prefix string) string {
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(err)
	}
	return prefix + "-" + hex.EncodeToString(raw[:])
}

type rawBroker struct {
	conn *amqp.Connection
	ch   *amqp.Channel
}

func openRawBroker(t *testing.T, url string) *rawBroker {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatalf("dial rabbit: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		t.Fatalf("open raw channel: %v", err)
	}
	t.Cleanup(func() {
		_ = ch.Close()
		_ = conn.Close()
	})
	return &rawBroker{conn: conn, ch: ch}
}

func (b *rawBroker) declareTopicQueue(t *testing.T, exchange, queue string, keys ...string) {
	t.Helper()
	if err := b.ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		t.Fatalf("declare exchange: %v", err)
	}
	if _, err := b.ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		t.Fatalf("declare queue: %v", err)
	}
	for _, key := range keys {
		if err := b.ch.QueueBind(queue, key, exchange, false, nil); err != nil {
			t.Fatalf("bind queue: %v", err)
		}
	}
}

func (b *rawBroker) getMessage(t *testing.T, queue string, timeout time.Duration) amqp.Delivery {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		delivery, ok, err := b.ch.Get(queue, true)
		if err != nil {
			t.Fatalf("get message from %s: %v", queue, err)
		}
		if ok {
			return delivery
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for message on %s", queue)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPublisherConfirmsReturnsAndExpectedQueues(t *testing.T) {
	url := testRabbitURL(t)
	exchange := uniqueName("framework.ex")
	queue := uniqueName("framework.q")
	raw := openRawBroker(t, url)
	raw.declareTopicQueue(t, exchange, queue, "users.deleted.v1")

	publisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config:         Config{URL: url, Exchange: exchange},
		ExpectedQueues: []string{queue},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	defer func() {
		_ = publisher.Close()
	}()

	envelope, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "user-delivery"},
		time.Now().UTC(),
		"corr-confirm",
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), envelope); err != nil {
		t.Fatalf("publish confirmed event: %v", err)
	}
	message := raw.getMessage(t, queue, 3*time.Second)
	if message.MessageId != envelope.ID || message.Type != "users.deleted.v1" ||
		message.CorrelationId != envelope.CorrelationID || message.DeliveryMode != amqp.Persistent {
		t.Fatalf("message properties = id:%q type:%q corr:%q mode:%d", message.MessageId, message.Type, message.CorrelationId, message.DeliveryMode)
	}
	var got outbox.Envelope
	if err := json.Unmarshal(message.Body, &got); err != nil {
		t.Fatalf("decode message body: %v", err)
	}
	if got.ID != envelope.ID || got.Type != envelope.Type {
		t.Fatalf("message envelope = %+v", got)
	}

	// Dropping the connection and publishing again reconnects on the next
	// attempt, matching recovery after a broker outage.
	publisher.mu.Lock()
	if publisher.conn != nil {
		_ = publisher.conn.Close()
	}
	publisher.mu.Unlock()
	reconnected, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "user-reconnect"},
		time.Now().UTC(),
		"corr-reconnect",
	)
	if err != nil {
		t.Fatalf("new reconnect envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), reconnected); err != nil {
		t.Fatalf("publish after connection loss: %v", err)
	}
	message = raw.getMessage(t, queue, 3*time.Second)
	if message.MessageId != reconnected.ID {
		t.Fatalf("reconnected message ID = %q, want %q", message.MessageId, reconnected.ID)
	}

	unroutable, err := outbox.NewEnvelope("users.unbound.v1", map[string]string{"x": "y"}, time.Now().UTC(), "corr-unroutable")
	if err != nil {
		t.Fatalf("new unroutable envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), unroutable); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("unroutable publish error = %v, want ErrUnroutable", err)
	}
	if _, err := NewPublisher(context.Background(), PublisherConfig{
		Config:         Config{URL: url, Exchange: exchange},
		ExpectedQueues: []string{uniqueName("missing-queue")},
	}); err == nil {
		t.Fatal("publisher accepted a missing expected queue")
	}
}

func TestConsumerRetriesTransientFailureAndAcknowledges(t *testing.T) {
	url := testRabbitURL(t)
	exchange := uniqueName("framework.ex")
	queue := uniqueName("framework.retry")
	cfg := ConsumerConfig{
		Config:         Config{URL: url, Exchange: exchange},
		Queue:          queue,
		RoutingKeys:    []string{"users.deleted.v1"},
		Prefetch:       1,
		MaxAttempts:    2,
		RetryDelay:     30 * time.Millisecond,
		HandlerTimeout: time.Second,
	}
	var attempts int
	handled := make(chan outbox.Envelope, 1)
	consumer, err := NewConsumer(context.Background(), cfg, func(_ context.Context, envelope outbox.Envelope) error {
		attempts++
		if attempts == 1 {
			return errors.New("transient consumer transaction failure")
		}
		handled <- envelope
		return nil
	})
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	publisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config:         Config{URL: url, Exchange: exchange},
		ExpectedQueues: []string{queue},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	defer func() {
		_ = publisher.Close()
	}()
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(ctx)
	}()

	envelope, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "user-retry"},
		time.Now().UTC(),
		"corr-retry",
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), envelope); err != nil {
		t.Fatalf("publish retry event: %v", err)
	}
	select {
	case got := <-handled:
		if got.ID != envelope.ID {
			t.Fatalf("handled event ID = %q, want %q", got.ID, envelope.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not retry and handle event")
	}
	if attempts != 2 {
		t.Fatalf("handler attempts = %d, want 2", attempts)
	}
	raw := openRawBroker(t, url)
	dlq, err := raw.ch.QueueDeclarePassive(DLQName(queue), true, false, false, false, nil)
	if err != nil {
		t.Fatalf("inspect DLQ: %v", err)
	}
	if dlq.Messages != 0 {
		t.Fatalf("DLQ messages after retry success = %d, want 0", dlq.Messages)
	}
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("consumer run: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func TestConsumerPoisonMessageReachesDeadLetterQueue(t *testing.T) {
	url := testRabbitURL(t)
	exchange := uniqueName("framework.ex")
	queue := uniqueName("framework.poison")
	cfg := ConsumerConfig{
		Config:         Config{URL: url, Exchange: exchange},
		Queue:          queue,
		RoutingKeys:    []string{"users.deleted.v1"},
		Prefetch:       1,
		MaxAttempts:    2,
		RetryDelay:     20 * time.Millisecond,
		HandlerTimeout: time.Second,
	}
	attemptCh := make(chan int, 8)
	attempts := 0
	consumer, err := NewConsumer(context.Background(), cfg, func(context.Context, outbox.Envelope) error {
		attempts++
		attemptCh <- attempts
		return errors.New("poison message")
	})
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	publisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config:         Config{URL: url, Exchange: exchange},
		ExpectedQueues: []string{queue},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	defer func() {
		_ = publisher.Close()
	}()
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- consumer.Run(ctx)
	}()

	poisonEnvelope, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "not-a-uuid"},
		time.Now().UTC(),
		"corr-poison",
	)
	if err != nil {
		t.Fatalf("new poison envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), poisonEnvelope); err != nil {
		t.Fatalf("publish poison message: %v", err)
	}
	for count := 0; count < 2; count++ {
		select {
		case <-attemptCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("poison handler attempt %d did not run", count+1)
		}
	}
	raw := openRawBroker(t, url)
	dead := raw.getMessage(t, DLQName(queue), 5*time.Second)
	if dead.MessageId != poisonEnvelope.ID {
		t.Fatalf("DLQ message ID = %q, want %q", dead.MessageId, poisonEnvelope.ID)
	}
	if got := retryAttempt(dead.Headers); got != 1 {
		t.Fatalf("DLQ retry attempt header = %d, want 1", got)
	}
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("consumer run: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func TestUnroutableEventIsNotMarkedSent(t *testing.T) {
	url := testRabbitURL(t)
	sqlBytes, err := os.ReadFile(filepath.Join(
		"..", "internal", "scaffold", "starter", "internal", "db", "migrations", "00003_outbox.sql",
	))
	if err != nil {
		t.Fatalf("read outbox migration: %v", err)
	}
	apptest.WithPostgres(t, fs.FS(fstest.MapFS{
		"00003_outbox.sql": &fstest.MapFile{Data: sqlBytes},
	}), func(db apptest.Postgres) {
		exchange := uniqueName("framework.unroutable")
		publisher, err := NewPublisher(context.Background(), PublisherConfig{
			Config: Config{URL: url, Exchange: exchange},
		})
		if err != nil {
			t.Fatalf("new publisher: %v", err)
		}
		defer func() {
			_ = publisher.Close()
		}()
		envelope, err := outbox.NewEnvelope(
			"users.unbound.v1",
			map[string]string{"user_id": "unroutable"},
			time.Now().UTC(),
			"corr-unbound",
		)
		if err != nil {
			t.Fatalf("new envelope: %v", err)
		}
		if err := pgx.BeginFunc(context.Background(), db.Pool, func(tx pgx.Tx) error {
			return outbox.Insert(context.Background(), tx, outbox.Config{}, envelope)
		}); err != nil {
			t.Fatalf("insert outbox event: %v", err)
		}
		relay, err := outbox.NewRelay(db.Pool, outbox.Config{
			MaxAttempts:    1,
			PublishTimeout: 2 * time.Second,
		}, nil, nil)
		if err != nil {
			t.Fatalf("new relay: %v", err)
		}
		result, err := relay.Pass(context.Background(), publisher.Publish)
		if err != nil {
			t.Fatalf("relay pass: %v", err)
		}
		if result.Failed != 1 || result.Sent != 0 {
			t.Fatalf("relay result = %+v, want Failed=1 Sent=0", result)
		}
		var status string
		var sentAt *time.Time
		if err := db.Pool.QueryRow(
			context.Background(),
			"SELECT status::text, sent_at FROM outbox_events WHERE id = $1::uuid",
			envelope.ID,
		).Scan(&status, &sentAt); err != nil {
			t.Fatalf("read outbox row: %v", err)
		}
		if status != "failed" || sentAt != nil {
			t.Fatalf("unroutable row status=%q sent_at=%v, want failed/null", status, sentAt)
		}
	})
}
