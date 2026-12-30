package rabbit

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrPublish means RabbitMQ did not confirm a publish.
var ErrPublish = errors.New("rabbit: publish failed")

// ErrUnroutable means RabbitMQ returned a mandatory message with no matching
// queue.
var ErrUnroutable = errors.New("rabbit: message is unroutable")

func dial(ctx context.Context, cfg Config) (*amqp.Connection, error) {
	dialer := net.Dialer{Timeout: cfg.ConnectTimeout}
	conn, err := amqp.DialConfig(cfg.URL, amqp.Config{
		Dial: func(network, addr string) (net.Conn, error) {
			dialCtx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
			defer cancel()
			return dialer.DialContext(dialCtx, network, addr)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("rabbit: connect: %w", err)
	}
	return conn, nil
}

func declareExchange(ch *amqp.Channel, exchange string) error {
	if err := ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("rabbit: declare exchange %q: %w", exchange, err)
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

func publishConfirmed(
	ctx context.Context,
	ch *amqp.Channel,
	returns <-chan amqp.Return,
	exchange string,
	routingKey string,
	mandatory bool,
	message amqp.Publishing,
) (string, error) {
	if ch == nil {
		return "error", fmt.Errorf("%w: channel is closed", ErrPublish)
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
