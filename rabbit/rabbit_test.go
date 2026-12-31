package rabbit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/JakeWritesCode/framework/apptest"
	"github.com/JakeWritesCode/framework/outbox"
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
	missingPublisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config:         Config{URL: url, Exchange: exchange},
		ExpectedQueues: []string{uniqueName("missing-queue")},
	})
	if err != nil {
		t.Fatalf("lazy publisher construction failed: %v", err)
	}
	defer func() { _ = missingPublisher.Close() }()
	if err := missingPublisher.Publish(context.Background(), unroutable); err == nil {
		t.Fatal("publisher accepted a missing expected queue")
	} else if !outbox.IsTransient(err) {
		t.Fatalf("missing expected queue error = %v, want transient transport/topology error", err)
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
	base := filepath.Join("..", "internal", "scaffold", "starter", "internal", "db", "migrations")
	outboxSQL, err := os.ReadFile(filepath.Join(base, "00003_outbox.sql"))
	if err != nil {
		t.Fatalf("read outbox migration: %v", err)
	}
	retriesSQL, err := os.ReadFile(filepath.Join(base, "00005_outbox_transport_retries.sql"))
	if err != nil {
		t.Fatalf("read outbox transport migration: %v", err)
	}
	apptest.WithPostgres(t, fs.FS(fstest.MapFS{
		"00003_outbox.sql":                   &fstest.MapFile{Data: outboxSQL},
		"00005_outbox_transport_retries.sql": &fstest.MapFile{Data: retriesSQL},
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

func TestPublisherEstablishesMissingExpectedBinding(t *testing.T) {
	url := testRabbitURL(t)
	exchange := uniqueName("framework.bindings")
	boundQueue := uniqueName("framework.bound")
	unboundQueue := uniqueName("framework.unbound")
	raw := openRawBroker(t, url)
	raw.declareTopicQueue(t, exchange, boundQueue, "users.deleted.v1")
	raw.declareTopicQueue(t, exchange, unboundQueue, "other.event")
	publisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config: Config{URL: url, Exchange: exchange},
		ExpectedBindings: []Binding{
			{Queue: boundQueue, RoutingKeys: []string{"users.deleted.v1"}},
			{Queue: unboundQueue, RoutingKeys: []string{"users.deleted.v1"}},
		},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	defer func() { _ = publisher.Close() }()
	for attempt := 1; attempt <= 2; attempt++ {
		envelope, err := outbox.NewEnvelope(
			"users.deleted.v1",
			map[string]string{"user_id": fmt.Sprintf("user-%d", attempt)},
			time.Now().UTC(),
			fmt.Sprintf("corr-binding-%d", attempt),
		)
		if err != nil {
			t.Fatalf("new envelope: %v", err)
		}
		if err := publisher.Publish(context.Background(), envelope); err != nil {
			t.Fatalf("publish attempt %d: %v", attempt, err)
		}
		for _, queue := range []string{boundQueue, unboundQueue} {
			message := raw.getMessage(t, queue, 3*time.Second)
			if message.MessageId != envelope.ID {
				t.Fatalf("attempt %d queue %s message ID = %q, want %q", attempt, queue, message.MessageId, envelope.ID)
			}
		}
		if attempt == 1 {
			publisher.mu.Lock()
			if publisher.conn != nil {
				_ = publisher.conn.Close()
			}
			publisher.mu.Unlock()
		}
	}
}

func TestPublisherBoundsStalledHandshakeAndCancellation(t *testing.T) {
	var mu sync.Mutex
	var accepted []net.Conn
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake broker: %v", err)
	}
	t.Cleanup(func() {
		_ = listener.Close()
		mu.Lock()
		for _, conn := range accepted {
			_ = conn.Close()
		}
		mu.Unlock()
	})
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted = append(accepted, conn)
			mu.Unlock()
		}
	}()
	envelope, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "stalled"},
		time.Now().UTC(),
		"corr-stalled",
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	fakeURL := "amqp://guest:guest@" + listener.Addr().String() + "/"

	t.Run("handshake deadline", func(t *testing.T) {
		publisher, err := NewPublisher(context.Background(), PublisherConfig{
			Config: Config{URL: fakeURL, Exchange: "test.ex", ConnectTimeout: 100 * time.Millisecond},
		})
		if err != nil {
			t.Fatalf("new publisher: %v", err)
		}
		defer func() { _ = publisher.Close() }()
		start := time.Now()
		err = publisher.Publish(context.Background(), envelope)
		elapsed := time.Since(start)
		if err == nil || !outbox.IsTransient(err) {
			t.Fatalf("stalled handshake error = %v, want transient", err)
		}
		if elapsed > time.Second {
			t.Fatalf("stalled handshake took %s, want bounded near 100ms", elapsed)
		}
	})

	t.Run("context cancellation", func(t *testing.T) {
		publisher, err := NewPublisher(context.Background(), PublisherConfig{
			Config: Config{URL: fakeURL, Exchange: "test.ex", ConnectTimeout: 5 * time.Second},
		})
		if err != nil {
			t.Fatalf("new publisher: %v", err)
		}
		defer func() { _ = publisher.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		start := time.Now()
		err = publisher.Publish(ctx, envelope)
		elapsed := time.Since(start)
		if err == nil || !outbox.IsTransient(err) {
			t.Fatalf("canceled handshake error = %v, want transient", err)
		}
		if elapsed > time.Second {
			t.Fatalf("canceled handshake took %s, want bounded near cancellation", elapsed)
		}
	})
}

func TestPublisherBoundsWriteStallAndReconnects(t *testing.T) {
	rabbitURL := testRabbitURL(t)
	parsed, err := url.Parse(rabbitURL)
	if err != nil {
		t.Fatalf("parse rabbit URL: %v", err)
	}
	upstream := parsed.Host
	if parsed.Port() == "" {
		upstream = net.JoinHostPort(parsed.Hostname(), "5672")
	}
	proxy := newStallProxy(t, upstream)
	exchange := uniqueName("framework.stall")
	queue := uniqueName("framework.stall.q")
	raw := openRawBroker(t, rabbitURL)
	raw.declareTopicQueue(t, exchange, queue, "users.deleted.v1")
	proxyURL := *parsed
	proxyURL.Host = proxy.addr
	publisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config:           Config{URL: proxyURL.String(), Exchange: exchange, ConnectTimeout: 200 * time.Millisecond},
		ExpectedBindings: []Binding{{Queue: queue, RoutingKeys: []string{"users.deleted.v1"}}},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	defer func() { _ = publisher.Close() }()

	warmup, err := outbox.NewEnvelope("users.deleted.v1", map[string]string{"user_id": "warmup"}, time.Now().UTC(), "corr-warmup")
	if err != nil {
		t.Fatalf("new warmup envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), warmup); err != nil {
		t.Fatalf("warmup publish: %v", err)
	}
	if message := raw.getMessage(t, queue, 3*time.Second); message.MessageId != warmup.ID {
		t.Fatalf("warmup message ID = %q, want %q", message.MessageId, warmup.ID)
	}

	proxy.setPaused(true)
	stalled, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": strings.Repeat("x", 4<<20)},
		time.Now().UTC(),
		"corr-stall",
	)
	if err != nil {
		t.Fatalf("new stalled envelope: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = publisher.Publish(ctx, stalled)
	elapsed := time.Since(start)
	if err == nil || !outbox.IsTransient(err) {
		t.Fatalf("stalled publish error = %v, want transient", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stalled publish took %s, want bounded", elapsed)
	}

	proxy.setPaused(false)
	recovered, err := outbox.NewEnvelope("users.deleted.v1", map[string]string{"user_id": "recovered"}, time.Now().UTC(), "corr-recovered")
	if err != nil {
		t.Fatalf("new recovery envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), recovered); err != nil {
		t.Fatalf("recovery publish after stalled connection: %v", err)
	}
	if message := raw.getMessage(t, queue, 5*time.Second); message.MessageId != recovered.ID {
		t.Fatalf("recovery message ID = %q, want %q", message.MessageId, recovered.ID)
	}
}

type stallProxy struct {
	addr     string
	upstream string
	listener net.Listener
	paused   atomic.Bool
	mu       sync.Mutex
	conns    []net.Conn
}

func newStallProxy(t *testing.T, upstream string) *stallProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stall proxy: %v", err)
	}
	proxy := &stallProxy{addr: listener.Addr().String(), upstream: upstream, listener: listener}
	go proxy.accept()
	t.Cleanup(proxy.close)
	return proxy
}

func (p *stallProxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.upstream)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(client, server) }()
		go func() {
			buffer := make([]byte, 32*1024)
			for {
				for p.paused.Load() {
					time.Sleep(5 * time.Millisecond)
				}
				count, err := client.Read(buffer)
				if err != nil {
					return
				}
				if _, err := server.Write(buffer[:count]); err != nil {
					return
				}
			}
		}()
	}
}

func (p *stallProxy) setPaused(paused bool) {
	p.paused.Store(paused)
}

func (p *stallProxy) close() {
	_ = p.listener.Close()
	p.mu.Lock()
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.mu.Unlock()
}

type fakeAcknowledger struct {
	mu    sync.Mutex
	acks  int
	nacks []bool
}

func (a *fakeAcknowledger) Ack(uint64, bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.acks++
	return nil
}

func (a *fakeAcknowledger) Nack(_ uint64, _ bool, requeue bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nacks = append(a.nacks, requeue)
	return nil
}

func (a *fakeAcknowledger) Reject(uint64, bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nacks = append(a.nacks, true)
	return nil
}

func testConsumerDelivery(t *testing.T, body []byte) amqp.Delivery {
	t.Helper()
	envelope, err := outbox.NewEnvelope("users.deleted.v1", map[string]string{"user_id": "user-1"}, time.Now().UTC(), "corr-test")
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if body == nil {
		body, err = json.Marshal(envelope)
		if err != nil {
			t.Fatalf("marshal envelope: %v", err)
		}
	}
	return amqp.Delivery{
		Acknowledger:  &fakeAcknowledger{},
		MessageId:     envelope.ID,
		Type:          envelope.Type,
		CorrelationId: envelope.CorrelationID,
		Timestamp:     envelope.OccurredAt,
		Body:          body,
	}
}

func TestConsumerShutdownOnLastAttemptDoesNotDeadLetter(t *testing.T) {
	delivery := testConsumerDelivery(t, nil)
	ack := delivery.Acknowledger.(*fakeAcknowledger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumer := &Consumer{
		cfg: ConsumerConfig{Queue: "test.q", MaxAttempts: 1, HandlerTimeout: time.Second},
		handler: func(context.Context, outbox.Envelope) error {
			cancel()
			return errors.New("interrupted by shutdown")
		},
	}
	if err := consumer.process(ctx, delivery); err == nil {
		t.Fatal("process returned nil for canceled handler")
	}
	if ack.acks != 0 || len(ack.nacks) != 0 {
		t.Fatalf("shutdown delivery ack=%d nacks=%v, want no acknowledgement", ack.acks, ack.nacks)
	}

	failureDelivery := testConsumerDelivery(t, nil)
	failureAck := failureDelivery.Acknowledger.(*fakeAcknowledger)
	failureConsumer := &Consumer{
		cfg: ConsumerConfig{Queue: "test.q", MaxAttempts: 1, HandlerTimeout: time.Second},
		handler: func(context.Context, outbox.Envelope) error {
			return errors.New("genuine final failure")
		},
	}
	if err := failureConsumer.process(context.Background(), failureDelivery); err != nil {
		t.Fatalf("genuine final failure process: %v", err)
	}
	if failureAck.acks != 0 || len(failureAck.nacks) != 1 || failureAck.nacks[0] {
		t.Fatalf("genuine final failure ack=%d nacks=%v, want one non-requeue Nack", failureAck.acks, failureAck.nacks)
	}

	successDelivery := testConsumerDelivery(t, nil)
	successAck := successDelivery.Acknowledger.(*fakeAcknowledger)
	successConsumer := &Consumer{
		cfg:     ConsumerConfig{Queue: "test.q", MaxAttempts: 1, HandlerTimeout: time.Second},
		handler: func(context.Context, outbox.Envelope) error { return nil },
	}
	if err := successConsumer.process(context.Background(), successDelivery); err != nil {
		t.Fatalf("successful commit process: %v", err)
	}
	if successAck.acks != 1 || len(successAck.nacks) != 0 {
		t.Fatalf("successful commit ack=%d nacks=%v", successAck.acks, successAck.nacks)
	}
}

func TestConsumerRetryPublishFailureLeavesDeliveryUnacknowledged(t *testing.T) {
	delivery := testConsumerDelivery(t, nil)
	ack := delivery.Acknowledger.(*fakeAcknowledger)
	calls := 0
	consumer := &Consumer{
		cfg: ConsumerConfig{Queue: "test.q", MaxAttempts: 3, HandlerTimeout: time.Second},
		handler: func(context.Context, outbox.Envelope) error {
			calls++
			return errors.New("retry me")
		},
	}
	err := consumer.process(context.Background(), delivery)
	if !errors.Is(err, errSessionBroken) {
		t.Fatalf("retry publish failure error = %v, want errSessionBroken", err)
	}
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1 before stopping broken session", calls)
	}
	if ack.acks != 0 || len(ack.nacks) != 0 {
		t.Fatalf("retry publish failure ack=%d nacks=%v, want no acknowledgement", ack.acks, ack.nacks)
	}
}

func TestConsumerRebuildsAfterRetryChannelCloses(t *testing.T) {
	url := testRabbitURL(t)
	exchange := uniqueName("framework.retry-channel")
	queue := uniqueName("framework.retry-channel.q")
	cfg := ConsumerConfig{
		Config:         Config{URL: url, Exchange: exchange},
		Queue:          queue,
		RoutingKeys:    []string{"users.deleted.v1"},
		MaxAttempts:    3,
		RetryDelay:     20 * time.Millisecond,
		HandlerTimeout: 2 * time.Second,
	}
	var calls atomic.Int32
	consumer, err := NewConsumer(context.Background(), cfg, func(context.Context, outbox.Envelope) error {
		attempt := calls.Add(1)
		if attempt == 1 {
			return errors.New("simulated transient handler failure")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- consumer.Run(consumerCtx) }()
	t.Cleanup(func() {
		cancelConsumer()
		select {
		case err := <-consumerDone:
			if err != nil {
				t.Errorf("consumer run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("consumer did not stop")
		}
	})
	consumer.mu.Lock()
	if consumer.retryCh != nil {
		_ = consumer.retryCh.Close()
	}
	consumer.mu.Unlock()

	publisher, err := NewPublisher(context.Background(), PublisherConfig{
		Config: Config{URL: url, Exchange: exchange},
		ExpectedBindings: []Binding{{
			Queue:       queue,
			RoutingKeys: []string{"users.deleted.v1"},
		}},
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	defer func() { _ = publisher.Close() }()
	envelope, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "retry-channel-user"},
		time.Now().UTC(),
		"corr-retry-channel",
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), envelope); err != nil {
		t.Fatalf("publish event: %v", err)
	}
	waitForHandlerCalls(t, &calls, 2)
	waitForQueueEmpty(t, url, queue)
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls after recovery = %d, want 2", got)
	}
	second, err := outbox.NewEnvelope(
		"users.deleted.v1",
		map[string]string{"user_id": "after-recovery"},
		time.Now().UTC(),
		"corr-after-recovery",
	)
	if err != nil {
		t.Fatalf("new second envelope: %v", err)
	}
	if err := publisher.Publish(context.Background(), second); err != nil {
		t.Fatalf("publish second event: %v", err)
	}
	waitForHandlerCalls(t, &calls, 3)
	waitForQueueEmpty(t, url, queue)
	if got := calls.Load(); got != 3 {
		t.Fatalf("handler calls after second event = %d, want 3", got)
	}
}

func waitForHandlerCalls(t *testing.T, calls *atomic.Int32, want int32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("handler calls = %d, want at least %d", calls.Load(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForQueueEmpty(t *testing.T, url, queue string) {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatalf("dial rabbit for queue check: %v", err)
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open queue check channel: %v", err)
	}
	defer func() { _ = ch.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		info, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		if err != nil {
			t.Fatalf("inspect queue %s: %v", queue, err)
		}
		if info.Messages == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %s still has %d messages", queue, info.Messages)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
