package rabbit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/JakeWritesCode/framework/outbox"
)

const retryHeader = "x-retry-attempt"

const (
	reconnectBaseDelay = 50 * time.Millisecond
	reconnectMaxDelay  = 2 * time.Second
)

var (
	errConsumerShutdown = errors.New("rabbit: consumer shutting down")
	errSessionBroken    = errors.New("rabbit: consumer session broken")
)

// Handler processes one decoded outbox envelope. Returning an error schedules
// a bounded retry and eventually dead-letters the message.
type Handler func(ctx context.Context, envelope outbox.Envelope) error

// Consumer receives events from one durable queue with bounded retries and a
// dead-letter queue. Broken sessions are rebuilt with backoff.
type Consumer struct {
	cfg          ConsumerConfig
	handler      Handler
	mu           sync.Mutex
	conn         *amqp.Connection
	raw          net.Conn
	consumeCh    *amqp.Channel
	retryCh      *amqp.Channel
	retryReturns chan amqp.Return
	deliveries   <-chan amqp.Delivery
	dlx          string
	dlq          string
	retryQueue   string
	deadKey      string
	closed       bool
}

// NewConsumer connects, declares the queue topology and starts consuming.
func NewConsumer(ctx context.Context, cfg ConsumerConfig, handler Handler) (*Consumer, error) {
	normalized, err := NormalizeConsumerConfig(cfg)
	if err != nil {
		return nil, err
	}
	if handler == nil {
		return nil, errors.New("rabbit: consumer handler is required")
	}
	consumer := &Consumer{
		cfg:        normalized,
		handler:    handler,
		dlx:        normalized.Queue + ".dlx",
		dlq:        DLQName(normalized.Queue),
		retryQueue: RetryQueueName(normalized.Queue),
		deadKey:    normalized.Queue + ".dead",
	}
	if err := consumer.connect(ctx); err != nil {
		return nil, err
	}
	return consumer, nil
}

func (c *Consumer) connect(ctx context.Context) error {
	conn, raw, err := dial(ctx, c.cfg.Config)
	if err != nil {
		return err
	}
	stopWatch := watchConnection(ctx, raw)
	defer stopWatch()
	if raw != nil {
		_ = raw.SetDeadline(boundDeadline(ctx, c.cfg.ConnectTimeout))
	}
	success := false
	defer func() {
		if !success {
			closeBrokerConnection(conn, raw, c.cfg.ConnectTimeout)
		}
	}()
	consumeCh, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("rabbit: open consume channel: %w", err)
	}
	if err := c.declareTopology(consumeCh); err != nil {
		return err
	}
	if err := consumeCh.Qos(c.cfg.Prefetch, 0, false); err != nil {
		return fmt.Errorf("rabbit: set consumer prefetch: %w", err)
	}
	deliveries, err := consumeCh.Consume(c.cfg.Queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("rabbit: consume queue %q: %w", c.cfg.Queue, err)
	}
	retryCh, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("rabbit: open retry channel: %w", err)
	}
	if err := retryCh.Confirm(false); err != nil {
		return fmt.Errorf("rabbit: enable retry confirms: %w", err)
	}
	retryReturns := retryCh.NotifyReturn(make(chan amqp.Return, 8))
	if raw != nil {
		_ = raw.SetDeadline(time.Time{})
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("rabbit: consumer is closed")
	}
	c.conn = conn
	c.raw = raw
	c.consumeCh = consumeCh
	c.retryCh = retryCh
	c.retryReturns = retryReturns
	c.deliveries = deliveries
	c.mu.Unlock()
	success = true
	return nil
}

func (c *Consumer) declareTopology(ch *amqp.Channel) error {
	if err := declareExchange(ch, c.cfg.Exchange); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(c.dlx, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("rabbit: declare dead-letter exchange: %w", err)
	}
	if _, err := ch.QueueDeclare(c.dlq, true, false, false, false, nil); err != nil {
		return fmt.Errorf("rabbit: declare dead-letter queue: %w", err)
	}
	if err := ch.QueueBind(c.dlq, c.deadKey, c.dlx, false, nil); err != nil {
		return fmt.Errorf("rabbit: bind dead-letter queue: %w", err)
	}
	retryDelayMS := c.cfg.RetryDelay.Milliseconds()
	if retryDelayMS < 1 {
		retryDelayMS = 1
	}
	if _, err := ch.QueueDeclare(
		c.retryQueue,
		true,
		false,
		false,
		false,
		amqp.Table{
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": c.cfg.Queue,
			"x-message-ttl":             retryDelayMS,
		},
	); err != nil {
		return fmt.Errorf("rabbit: declare retry queue: %w", err)
	}
	if _, err := ch.QueueDeclare(
		c.cfg.Queue,
		true,
		false,
		false,
		false,
		amqp.Table{
			"x-dead-letter-exchange":    c.dlx,
			"x-dead-letter-routing-key": c.deadKey,
		},
	); err != nil {
		return fmt.Errorf("rabbit: declare consumer queue %q: %w", c.cfg.Queue, err)
	}
	for _, key := range c.cfg.RoutingKeys {
		if err := ch.QueueBind(c.cfg.Queue, key, c.cfg.Exchange, false, nil); err != nil {
			return fmt.Errorf("rabbit: bind %q for %q: %w", c.cfg.Queue, key, err)
		}
	}
	return nil
}

// DeadLetterQueue returns the durable dead-letter queue name.
func (c *Consumer) DeadLetterQueue() string { return c.dlq }

// RetryQueue returns the durable retry queue name.
func (c *Consumer) RetryQueue() string { return c.retryQueue }

// Run processes deliveries until ctx is cancelled or the consumer is closed.
// A broken session is closed, leaving unacknowledged deliveries for RabbitMQ
// to requeue, then rebuilt with bounded backoff.
func (c *Consumer) Run(ctx context.Context) error {
	defer func() {
		_ = c.Close()
	}()
	backoff := reconnectBaseDelay
	for {
		if ctx.Err() != nil {
			return nil
		}
		c.mu.Lock()
		deliveries := c.deliveries
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return nil
		}
		if deliveries == nil {
			if err := c.reconnect(ctx, &backoff); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				c.closeSession()
				if err := waitBackoff(ctx, &backoff); err != nil {
					return nil
				}
				continue
			}
			err := c.process(ctx, delivery)
			if err != nil {
				if errors.Is(err, errConsumerShutdown) || ctx.Err() != nil {
					return nil
				}
				c.closeSession()
				if waitErr := waitBackoff(ctx, &backoff); waitErr != nil {
					return nil
				}
				continue
			}
			backoff = reconnectBaseDelay
		}
	}
}

func (c *Consumer) reconnect(ctx context.Context, backoff *time.Duration) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := c.connect(ctx)
		if err == nil {
			*backoff = reconnectBaseDelay
			return nil
		}
		if waitErr := waitBackoff(ctx, backoff); waitErr != nil {
			return waitErr
		}
	}
}

func waitBackoff(ctx context.Context, backoff *time.Duration) error {
	timer := time.NewTimer(*backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	*backoff *= 2
	if *backoff > reconnectMaxDelay {
		*backoff = reconnectMaxDelay
	}
	return nil
}

func (c *Consumer) detachSession() (*amqp.Connection, net.Conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn := c.conn
	raw := c.raw
	c.conn = nil
	c.raw = nil
	c.consumeCh = nil
	c.retryCh = nil
	c.retryReturns = nil
	c.deliveries = nil
	return conn, raw
}

func (c *Consumer) closeSession() {
	conn, raw := c.detachSession()
	closeBrokerConnection(conn, raw, c.cfg.ConnectTimeout)
}

func (c *Consumer) process(ctx context.Context, delivery amqp.Delivery) error {
	if ctx.Err() != nil {
		return errConsumerShutdown
	}
	start := time.Now()
	attempt := retryAttempt(delivery.Headers) + 1
	handlerCtx, cancel := context.WithTimeout(ctx, c.cfg.HandlerTimeout)
	envelope, decodeErr := decodeEnvelope(delivery.Body)
	var err error
	errorClass := ""
	if decodeErr != nil {
		err = decodeErr
		errorClass = "invalid_message"
	} else {
		err = c.handler(handlerCtx, envelope)
		if err != nil {
			errorClass = "handler_failed"
		}
	}
	parentCanceled := ctx.Err() != nil
	cancel()
	duration := time.Since(start)

	if err == nil {
		if ackErr := delivery.Ack(false); ackErr != nil {
			c.observeConsume("ack_failed", duration)
			c.logDelivery(delivery, envelope, attempt, "error", "ack_failed", duration)
			return errSessionBroken
		}
		c.observeConsume("ack", duration)
		c.logDelivery(delivery, envelope, attempt, "ok", "", duration)
		return nil
	}
	if parentCanceled {
		c.observeConsume("shutdown", duration)
		c.logDelivery(delivery, envelope, attempt, "error", "shutdown", duration)
		return errConsumerShutdown
	}

	if attempt >= c.cfg.MaxAttempts {
		if nackErr := delivery.Nack(false, false); nackErr != nil {
			c.observeConsume("dead_letter_failed", duration)
			c.logDelivery(delivery, envelope, attempt, "error", "dead_letter_failed", duration)
			return errSessionBroken
		}
		c.observeConsume("dead_letter", duration)
		c.logDelivery(delivery, envelope, attempt, "error", errorClass, duration)
		return nil
	}

	headers := amqp.Table{}
	for key, value := range delivery.Headers {
		headers[key] = value
	}
	headers[retryHeader] = int32(attempt)
	message := publishingForEnvelope(
		delivery.MessageId,
		delivery.Type,
		delivery.CorrelationId,
		delivery.Timestamp,
		delivery.Body,
		headers,
	)
	if delivery.ContentType != "" {
		message.ContentType = delivery.ContentType
	}
	c.mu.Lock()
	retryCh := c.retryCh
	retryReturns := c.retryReturns
	raw := c.raw
	c.mu.Unlock()
	publishCtx, publishCancel := context.WithTimeout(ctx, c.cfg.HandlerTimeout)
	_, publishErr := publishConfirmed(
		publishCtx,
		raw,
		retryCh,
		retryReturns,
		"",
		c.retryQueue,
		true,
		c.cfg.ConnectTimeout,
		message,
	)
	publishCancel()
	if publishErr != nil {
		c.observeConsume("retry_error", duration)
		c.logDelivery(delivery, envelope, attempt, "error", "retry_publish_failed", duration)
		return errSessionBroken
	}
	if ackErr := delivery.Ack(false); ackErr != nil {
		c.observeConsume("ack_failed", duration)
		c.logDelivery(delivery, envelope, attempt, "error", "ack_failed", duration)
		return errSessionBroken
	}
	c.observeConsume("retry", duration)
	c.logDelivery(delivery, envelope, attempt, "error", errorClass, duration)
	return nil
}

func decodeEnvelope(body []byte) (outbox.Envelope, error) {
	var envelope outbox.Envelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return outbox.Envelope{}, fmt.Errorf("decode envelope: %w", err)
	}
	if envelope.ID == "" || envelope.Type == "" || len(envelope.Payload) == 0 || !json.Valid(envelope.Payload) {
		return outbox.Envelope{}, errors.New("invalid envelope")
	}
	return envelope, nil
}

func retryAttempt(headers amqp.Table) int {
	if headers == nil {
		return 0
	}
	value, ok := headers[retryHeader]
	if !ok {
		return 0
	}
	switch number := value.(type) {
	case int:
		return number
	case int8:
		return int(number)
	case int16:
		return int(number)
	case int32:
		return int(number)
	case int64:
		return int(number)
	case uint:
		return int(number)
	case uint8:
		return int(number)
	case uint16:
		return int(number)
	case uint32:
		return int(number)
	case uint64:
		return int(number)
	default:
		return 0
	}
}

func (c *Consumer) observeConsume(outcome string, duration time.Duration) {
	if c.cfg.Metrics != nil {
		c.cfg.Metrics.ObserveConsume(c.cfg.Queue, outcome, duration)
	}
}

func (c *Consumer) logDelivery(
	delivery amqp.Delivery,
	envelope outbox.Envelope,
	attempt int,
	outcome string,
	errorClass string,
	duration time.Duration,
) {
	if c.cfg.Logger == nil {
		return
	}
	eventID := envelope.ID
	if eventID == "" {
		eventID = delivery.MessageId
	}
	eventType := envelope.Type
	if eventType == "" {
		eventType = delivery.Type
	}
	correlationID := envelope.CorrelationID
	if correlationID == "" {
		correlationID = delivery.CorrelationId
	}
	attrs := []any{
		"request_id", correlationID,
		"correlation_id", correlationID,
		"operation", "rabbit.consume",
		"queue", c.cfg.Queue,
		"event_id", eventID,
		"event_type", eventType,
		"attempt", attempt,
		"outcome", outcome,
		"duration_ms", float64(duration) / float64(time.Millisecond),
	}
	if errorClass != "" {
		attrs = append(attrs, "error_class", errorClass)
	}
	c.cfg.Logger.Info("rabbit message delivery completed", attrs...)
}

// Close closes the consumer connection within the configured bounded timeout.
func (c *Consumer) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	raw := c.raw
	c.conn = nil
	c.raw = nil
	c.consumeCh = nil
	c.retryCh = nil
	c.retryReturns = nil
	c.deliveries = nil
	c.mu.Unlock()
	closeBrokerConnection(conn, raw, c.cfg.ConnectTimeout)
	return nil
}
