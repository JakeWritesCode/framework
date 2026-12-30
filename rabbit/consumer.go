package rabbit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"example.com/you/framework/outbox"
)

const retryHeader = "x-retry-attempt"

// Handler processes one decoded outbox envelope. Returning an error schedules
// a bounded retry and eventually dead-letters the message.
type Handler func(ctx context.Context, envelope outbox.Envelope) error

// Consumer receives events from one durable queue with bounded retries and a
// dead-letter queue.
type Consumer struct {
	cfg          ConsumerConfig
	handler      Handler
	mu           sync.Mutex
	conn         *amqp.Connection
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
	conn, err := dial(ctx, c.cfg.Config)
	if err != nil {
		return err
	}
	success := false
	defer func() {
		if !success {
			_ = conn.Close()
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
	c.conn = conn
	c.consumeCh = consumeCh
	c.retryCh = retryCh
	c.retryReturns = retryReturns
	c.deliveries = deliveries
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

// Run processes deliveries until ctx is cancelled or the delivery channel
// closes. The consumer is closed before Run returns.
func (c *Consumer) Run(ctx context.Context) error {
	defer func() {
		_ = c.Close()
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case delivery, ok := <-c.deliveries:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return errors.New("rabbit: delivery channel closed")
			}
			c.process(ctx, delivery)
		}
	}
}

func (c *Consumer) process(ctx context.Context, delivery amqp.Delivery) {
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
	cancel()
	duration := time.Since(start)

	if err == nil {
		if ackErr := delivery.Ack(false); ackErr != nil {
			c.observeConsume("ack_failed", duration)
			c.logDelivery(delivery, envelope, attempt, "error", "ack_failed", duration)
			return
		}
		c.observeConsume("ack", duration)
		c.logDelivery(delivery, envelope, attempt, "ok", "", duration)
		return
	}

	if attempt >= c.cfg.MaxAttempts {
		if nackErr := delivery.Nack(false, false); nackErr != nil {
			c.observeConsume("dead_letter_failed", duration)
			c.logDelivery(delivery, envelope, attempt, "error", "dead_letter_failed", duration)
			return
		}
		c.observeConsume("dead_letter", duration)
		c.logDelivery(delivery, envelope, attempt, "error", errorClass, duration)
		return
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
	publishCtx, publishCancel := context.WithTimeout(ctx, c.cfg.HandlerTimeout)
	_, publishErr := publishConfirmed(
		publishCtx,
		c.retryCh,
		c.retryReturns,
		"",
		c.retryQueue,
		true,
		message,
	)
	publishCancel()
	if publishErr != nil {
		_ = delivery.Nack(false, true)
		c.observeConsume("retry_error", duration)
		c.logDelivery(delivery, envelope, attempt, "error", "retry_publish_failed", duration)
		return
	}
	if ackErr := delivery.Ack(false); ackErr != nil {
		c.observeConsume("ack_failed", duration)
		c.logDelivery(delivery, envelope, attempt, "error", "ack_failed", duration)
		return
	}
	c.observeConsume("retry", duration)
	c.logDelivery(delivery, envelope, attempt, "error", errorClass, duration)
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

// Close closes the consumer channels and connection.
func (c *Consumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.retryCh != nil && !c.retryCh.IsClosed() {
		_ = c.retryCh.Close()
	}
	if c.consumeCh != nil && !c.consumeCh.IsClosed() {
		_ = c.consumeCh.Close()
	}
	if c.conn != nil && !c.conn.IsClosed() {
		_ = c.conn.Close()
	}
	return nil
}
