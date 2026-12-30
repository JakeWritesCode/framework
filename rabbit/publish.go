package rabbit

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrPublish means RabbitMQ did not confirm a publish.
var ErrPublish = errors.New("rabbit: publish failed")

// ErrUnroutable means RabbitMQ returned a mandatory message with no matching
// queue.
var ErrUnroutable = errors.New("rabbit: message is unroutable")

const maxCloseTimeout = 2 * time.Second

func dial(ctx context.Context, cfg Config) (*amqp.Connection, net.Conn, error) {
	dialer := net.Dialer{Timeout: cfg.ConnectTimeout}
	var raw net.Conn
	var rawMu sync.Mutex
	setRaw := func(conn net.Conn) {
		rawMu.Lock()
		raw = conn
		rawMu.Unlock()
	}
	done := make(chan struct{})
	var watchOnce sync.Once
	stopWatch := func() { watchOnce.Do(func() { close(done) }) }
	defer stopWatch()
	go func() {
		select {
		case <-ctx.Done():
			rawMu.Lock()
			conn := raw
			rawMu.Unlock()
			if conn != nil {
				_ = conn.SetDeadline(time.Now())
				_ = conn.Close()
			}
		case <-done:
		}
	}()
	conn, err := amqp.DialConfig(cfg.URL, amqp.Config{
		Dial: func(network, addr string) (net.Conn, error) {
			dialCtx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
			defer cancel()
			netConn, err := dialer.DialContext(dialCtx, network, addr)
			if err != nil {
				return nil, err
			}
			if err := netConn.SetDeadline(time.Now().Add(cfg.ConnectTimeout)); err != nil {
				_ = netConn.Close()
				return nil, err
			}
			setRaw(netConn)
			return netConn, nil
		},
	})
	if err != nil {
		rawMu.Lock()
		rawConn := raw
		rawMu.Unlock()
		if rawConn != nil {
			_ = rawConn.Close()
		}
		return nil, nil, fmt.Errorf("rabbit: connect: %w", err)
	}
	rawMu.Lock()
	rawConn := raw
	rawMu.Unlock()
	if rawConn != nil {
		_ = rawConn.SetDeadline(time.Time{})
	}
	return conn, rawConn, nil
}

func declareExchange(ch *amqp.Channel, exchange string) error {
	if err := ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("rabbit: declare exchange %q: %w", exchange, err)
	}
	return nil
}

func establishBindings(ch *amqp.Channel, cfg PublisherConfig) error {
	for _, queue := range cfg.ExpectedQueues {
		if _, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil); err != nil {
			return fmt.Errorf("rabbit: expected queue %q is unavailable: %w", queue, err)
		}
	}
	for _, binding := range cfg.ExpectedBindings {
		if _, err := ch.QueueDeclarePassive(binding.Queue, true, false, false, false, nil); err != nil {
			return fmt.Errorf("rabbit: expected queue %q is unavailable: %w", binding.Queue, err)
		}
		for _, key := range binding.RoutingKeys {
			if err := ch.QueueBind(binding.Queue, key, cfg.Exchange, false, nil); err != nil {
				return fmt.Errorf("rabbit: bind queue %q for %q: %w", binding.Queue, key, err)
			}
		}
	}
	return nil
}

func drainReturns(returns <-chan amqp.Return) {
	if returns == nil {
		return
	}
	for {
		select {
		case _, ok := <-returns:
			if !ok {
				return
			}
		default:
			return
		}
	}
}

func watchConnection(ctx context.Context, raw net.Conn) func() {
	if raw == nil {
		return func() {}
	}
	done := make(chan struct{})
	var once sync.Once
	go func() {
		select {
		case <-ctx.Done():
			_ = raw.SetDeadline(time.Now())
			_ = raw.Close()
		case <-done:
		}
	}()
	return func() {
		once.Do(func() { close(done) })
	}
}

func boundDeadline(ctx context.Context, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		return ctxDeadline
	}
	return deadline
}

func closeBrokerConnection(conn *amqp.Connection, raw net.Conn, timeout time.Duration) {
	if timeout <= 0 || timeout > maxCloseTimeout {
		timeout = maxCloseTimeout
	}
	if conn != nil && !conn.IsClosed() {
		_ = conn.CloseDeadline(time.Now().Add(timeout))
	}
	if raw != nil {
		_ = raw.SetDeadline(time.Now().Add(timeout))
		_ = raw.Close()
	}
}

func publishConfirmed(
	ctx context.Context,
	raw net.Conn,
	ch *amqp.Channel,
	returns <-chan amqp.Return,
	exchange string,
	routingKey string,
	mandatory bool,
	timeout time.Duration,
	message amqp.Publishing,
) (string, error) {
	if ch == nil {
		return "error", fmt.Errorf("%w: channel is closed", ErrPublish)
	}
	stopWatch := watchConnection(ctx, raw)
	defer stopWatch()
	if raw != nil {
		_ = raw.SetWriteDeadline(boundDeadline(ctx, timeout))
		defer func() { _ = raw.SetWriteDeadline(time.Time{}) }()
	}
	drainReturns(returns)
	confirmation, err := ch.PublishWithDeferredConfirmWithContext(
		ctx,
		exchange,
		routingKey,
		mandatory,
		false,
		message,
	)
	if err != nil {
		return "error", fmt.Errorf("%w: %w", ErrPublish, err)
	}
	if confirmation == nil {
		return "error", fmt.Errorf("%w: publisher confirms are not enabled", ErrPublish)
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return "error", fmt.Errorf("%w: %w", ErrPublish, err)
	}
	if !acked {
		return "nacked", fmt.Errorf("%w: nacked by broker", ErrPublish)
	}
	if returns != nil {
		select {
		case returned, ok := <-returns:
			if ok {
				return "returned", fmt.Errorf(
					"%w: reply_code=%d",
					ErrUnroutable,
					returned.ReplyCode,
				)
			}
		default:
		}
	}
	return "confirmed", nil
}

func publishingForEnvelope(envelopeID, eventType, correlationID string, occurredAt time.Time, body []byte, headers amqp.Table) amqp.Publishing {
	return amqp.Publishing{
		Headers:       headers,
		ContentType:   "application/json",
		DeliveryMode:  amqp.Persistent,
		CorrelationId: correlationID,
		MessageId:     envelopeID,
		Timestamp:     occurredAt,
		Type:          eventType,
		Body:          body,
	}
}
