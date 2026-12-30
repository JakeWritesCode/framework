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

// Publisher publishes outbox envelopes to a durable topic exchange with
// mandatory routing and publisher confirms.
type Publisher struct {
	cfg     PublisherConfig
	mu      sync.Mutex
	conn    *amqp.Connection
	ch      *amqp.Channel
	returns chan amqp.Return
	closed  bool
}

// NewPublisher connects, declares the exchange and verifies expected queues.
func NewPublisher(ctx context.Context, cfg PublisherConfig) (*Publisher, error) {
	shared, err := NormalizeConfig(cfg.Config)
	if err != nil {
		return nil, err
	}
	cfg.Config = shared
	publisher := &Publisher{cfg: cfg}
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if err := publisher.connectLocked(ctx); err != nil {
		return nil, err
	}
	return publisher, nil
}

func (p *Publisher) connectLocked(ctx context.Context) error {
	p.resetLocked()
	conn, err := dial(ctx, p.cfg.Config)
	if err != nil {
		return err
	}
	success := false
	defer func() {
		if !success {
			_ = conn.Close()
		}
	}()
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("rabbit: open publish channel: %w", err)
	}
	if err := declareExchange(ch, p.cfg.Exchange); err != nil {
		return err
	}
	for _, queue := range p.cfg.ExpectedQueues {
		if queue == "" {
			continue
		}
		if _, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil); err != nil {
			return fmt.Errorf("rabbit: expected queue %q is unavailable: %w", queue, err)
		}
	}
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("rabbit: enable publisher confirms: %w", err)
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 8))
	p.conn = conn
	p.ch = ch
	p.returns = returns
	success = true
	return nil
}

func (p *Publisher) resetLocked() {
	if p.ch != nil && !p.ch.IsClosed() {
		_ = p.ch.Close()
	}
	if p.conn != nil && !p.conn.IsClosed() {
		_ = p.conn.Close()
	}
	p.ch = nil
	p.conn = nil
	p.returns = nil
}

func (p *Publisher) ensureLocked(ctx context.Context) error {
	if p.closed {
		return errors.New("rabbit: publisher is closed")
	}
	if p.conn != nil && !p.conn.IsClosed() && p.ch != nil && !p.ch.IsClosed() {
		return nil
	}
	return p.connectLocked(ctx)
}

// Publish sends one envelope and waits for a publisher confirm. A mandatory
// message returned by RabbitMQ is reported as ErrUnroutable.
func (p *Publisher) Publish(ctx context.Context, envelope outbox.Envelope) error {
	body, err := json.Marshal(envelope)
	if err != nil {
		return fmt.Errorf("rabbit: encode envelope: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.ensureLocked(ctx); err != nil {
		return err
	}
	message := publishingForEnvelope(
		envelope.ID,
		envelope.Type,
		envelope.CorrelationID,
		envelope.OccurredAt,
		body,
		nil,
	)
	start := time.Now()
	outcome, err := publishConfirmed(
		ctx,
		p.ch,
		p.returns,
		p.cfg.Exchange,
		envelope.Type,
		true,
		message,
	)
	duration := time.Since(start)
	if p.cfg.Metrics != nil {
		p.cfg.Metrics.ObservePublish(p.cfg.Exchange, outcome, duration)
	}
	if err != nil {
		if !errors.Is(err, ErrUnroutable) {
			p.resetLocked()
		}
		return err
	}
	return nil
}

// Close closes the publisher connection.
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.resetLocked()
	return nil
}
