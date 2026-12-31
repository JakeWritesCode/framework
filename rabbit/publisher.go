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

// Publisher publishes outbox envelopes to a durable topic exchange with
// mandatory routing and publisher confirms. Connections are established
// lazily on publish so a broker outage does not prevent host startup.
type Publisher struct {
	cfg     PublisherConfig
	mu      sync.Mutex
	conn    *amqp.Connection
	raw     net.Conn
	ch      *amqp.Channel
	returns chan amqp.Return
	closed  bool
}

// NewPublisher validates configuration; it connects lazily on the first
// publish so hosts can start while RabbitMQ is unavailable.
func NewPublisher(_ context.Context, cfg PublisherConfig) (*Publisher, error) {
	normalized, err := NormalizePublisherConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Publisher{cfg: normalized}, nil
}

func (p *Publisher) connectLocked(ctx context.Context) error {
	p.resetLocked()
	conn, raw, err := dial(ctx, p.cfg.Config)
	if err != nil {
		return err
	}
	stopWatch := watchConnection(ctx, raw)
	defer stopWatch()
	if raw != nil {
		_ = raw.SetDeadline(boundDeadline(ctx, p.cfg.ConnectTimeout))
	}
	success := false
	defer func() {
		if !success {
			closeBrokerConnection(conn, raw, p.cfg.ConnectTimeout)
		}
	}()
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("rabbit: open publish channel: %w", err)
	}
	if err := declareExchange(ch, p.cfg.Exchange); err != nil {
		return err
	}
	if err := establishBindings(ch, p.cfg); err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("rabbit: enable publisher confirms: %w", err)
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 8))
	if raw != nil {
		_ = raw.SetDeadline(time.Time{})
	}
	p.conn = conn
	p.raw = raw
	p.ch = ch
	p.returns = returns
	success = true
	return nil
}

func (p *Publisher) resetLocked() {
	conn := p.conn
	raw := p.raw
	p.ch = nil
	p.conn = nil
	p.raw = nil
	p.returns = nil
	if conn != nil || raw != nil {
		closeBrokerConnection(conn, raw, p.cfg.ConnectTimeout)
	}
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
// message returned by RabbitMQ is reported as ErrUnroutable. Transport and
// broker availability errors are marked transient for the outbox relay.
func (p *Publisher) Publish(ctx context.Context, envelope outbox.Envelope) error {
	body, err := json.Marshal(envelope)
	if err != nil {
		return fmt.Errorf("rabbit: encode envelope: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.ensureLocked(ctx); err != nil {
		return outbox.Transient(err)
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
		p.raw,
		p.ch,
		p.returns,
		p.cfg.Exchange,
		envelope.Type,
		true,
		p.cfg.ConnectTimeout,
		message,
	)
	duration := time.Since(start)
	if p.cfg.Metrics != nil {
		p.cfg.Metrics.ObservePublish(p.cfg.Exchange, outcome, duration)
	}
	if err != nil {
		if errors.Is(err, ErrUnroutable) {
			return err
		}
		p.resetLocked()
		return outbox.Transient(err)
	}
	return nil
}

// Close closes the publisher connection within a bounded timeout.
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
