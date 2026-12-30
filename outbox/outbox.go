// Package outbox defines transactional outbox envelopes, configuration and inserts.
package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrTransient marks a publish failure as a transport or broker outage.
// The relay keeps transient failures pending with capped backoff and does not
// consume the event's terminal attempt budget.
var ErrTransient = errors.New("outbox: transient publish failure")

// Transient wraps a publish failure as retryable without exhausting attempts.
func Transient(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrTransient) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrTransient, err)
}

// IsTransient reports whether err is a transient transport failure.
func IsTransient(err error) bool {
	return errors.Is(err, ErrTransient)
}

// Mode controls how new outbox rows are persisted.
type Mode string

const (
	// ModePending starts rows pending for later delivery.
	ModePending Mode = "pending"
	// ModeLocalOnly marks rows local-only with a bounded retention period.
	ModeLocalOnly Mode = "local_only"
)

const (
	defaultLocalRetention = 7 * 24 * time.Hour
	defaultRelayInterval  = time.Second
	defaultRelayBatchSize = 20
	defaultLeaseDuration  = 30 * time.Second
	defaultPublishTimeout = 10 * time.Second
	defaultBaseBackoff    = 5 * time.Second
	defaultMaxBackoff     = 5 * time.Minute
	defaultMaxAttempts    = 5
)

// Config configures outbox insertion and relay defaults.
type Config struct {
	Mode           Mode
	LocalRetention time.Duration

	RelayInterval  time.Duration
	RelayBatchSize int
	LeaseDuration  time.Duration
	PublishTimeout time.Duration
	BaseBackoff    time.Duration
	MaxBackoff     time.Duration
	MaxAttempts    int
}

// ParseMode parses a configured outbox mode.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", ModePending:
		return ModePending, nil
	case ModeLocalOnly:
		return ModeLocalOnly, nil
	default:
		return "", fmt.Errorf("outbox: unknown mode %q", raw)
	}
}

// Normalize validates config and applies defaults.
func Normalize(cfg Config) (Config, error) {
	mode, err := ParseMode(string(cfg.Mode))
	if err != nil {
		return Config{}, err
	}
	cfg.Mode = mode
	if cfg.LocalRetention < 0 {
		return Config{}, errors.New("outbox: local retention must not be negative")
	}
	if cfg.LocalRetention == 0 {
		cfg.LocalRetention = defaultLocalRetention
	}
	for name, value := range map[string]time.Duration{
		"relay interval":  cfg.RelayInterval,
		"lease duration":  cfg.LeaseDuration,
		"publish timeout": cfg.PublishTimeout,
		"base backoff":    cfg.BaseBackoff,
		"max backoff":     cfg.MaxBackoff,
	} {
		if value < 0 {
			return Config{}, fmt.Errorf("outbox: %s must not be negative", name)
		}
	}
	if cfg.RelayInterval == 0 {
		cfg.RelayInterval = defaultRelayInterval
	}
	if cfg.RelayBatchSize < 0 {
		return Config{}, errors.New("outbox: relay batch size must not be negative")
	}
	if cfg.RelayBatchSize == 0 {
		cfg.RelayBatchSize = defaultRelayBatchSize
	}
	if cfg.LeaseDuration == 0 {
		cfg.LeaseDuration = defaultLeaseDuration
	}
	if cfg.PublishTimeout == 0 {
		cfg.PublishTimeout = defaultPublishTimeout
	}
	if cfg.LeaseDuration <= cfg.PublishTimeout {
		return Config{}, errors.New("outbox: lease duration must be longer than publish timeout")
	}
	if cfg.BaseBackoff == 0 {
		cfg.BaseBackoff = defaultBaseBackoff
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	if cfg.MaxBackoff < cfg.BaseBackoff {
		return Config{}, errors.New("outbox: max backoff must not be shorter than base backoff")
	}
	if cfg.MaxAttempts < 0 {
		return Config{}, errors.New("outbox: max attempts must not be negative")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = defaultMaxAttempts
	}
	return cfg, nil
}

// RelayConfigFrom returns the normalized relay settings from cfg.
func RelayConfigFrom(cfg Config) (RelayConfig, error) {
	normalized, err := Normalize(cfg)
	if err != nil {
		return RelayConfig{}, err
	}
	return RelayConfig{
		WorkerID:         "outbox",
		BatchSize:        normalized.RelayBatchSize,
		LeaseDuration:    normalized.LeaseDuration,
		PublishTimeout:   normalized.PublishTimeout,
		BaseBackoff:      normalized.BaseBackoff,
		MaxBackoff:       normalized.MaxBackoff,
		MaxAttempts:      normalized.MaxAttempts,
		IntervalDuration: normalized.RelayInterval,
	}, nil
}

// Envelope is the versioned event envelope stored in the outbox and delivered
// to subscribers.
type Envelope struct {
	ID            string          `json:"id"`
	Type          string          `json:"type"`
	OccurredAt    time.Time       `json:"occurred_at"`
	CorrelationID string          `json:"correlation_id"`
	Payload       json.RawMessage `json:"payload"`
}

// NewEnvelope builds an event envelope with a fresh UUID and JSON payload.
func NewEnvelope(eventType string, payload any, occurredAt time.Time, correlationID string) (Envelope, error) {
	eventType = strings.TrimSpace(eventType)
	if eventType == "" {
		return Envelope{}, errors.New("outbox: event type is required")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("outbox: encode payload: %w", err)
	}
	id, err := newUUID()
	if err != nil {
		return Envelope{}, err
	}
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}
	return Envelope{
		ID:            id,
		Type:          eventType,
		OccurredAt:    occurredAt.UTC(),
		CorrelationID: correlationID,
		Payload:       raw,
	}, nil
}

func newUUID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("outbox: generate event id: %w", err)
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	var buf [36]byte
	hex.Encode(buf[0:8], raw[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], raw[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], raw[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], raw[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], raw[10:16])
	return string(buf[:]), nil
}

// Insert writes one event row using the caller's transaction.
func Insert(ctx context.Context, tx pgx.Tx, cfg Config, envelope Envelope) error {
	if tx == nil {
		return errors.New("outbox: nil transaction")
	}
	if strings.TrimSpace(envelope.ID) == "" || strings.TrimSpace(envelope.Type) == "" {
		return errors.New("outbox: envelope id and type are required")
	}
	if len(envelope.Payload) == 0 || !json.Valid(envelope.Payload) {
		return errors.New("outbox: envelope payload must be valid JSON")
	}
	normalized, err := Normalize(cfg)
	if err != nil {
		return err
	}
	status := "pending"
	var expiresAt *time.Time
	if normalized.Mode == ModeLocalOnly {
		status = "local_only"
		expiry := envelope.OccurredAt.Add(normalized.LocalRetention)
		expiresAt = &expiry
	}
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO outbox_events
			(id, type, payload, correlation_id, occurred_at, available_at, status, expires_at)
		 VALUES ($1::uuid, $2, $3::jsonb, $4, $5, $5, $6, $7)`,
		envelope.ID,
		envelope.Type,
		string(envelope.Payload),
		envelope.CorrelationID,
		envelope.OccurredAt,
		status,
		expiresAt,
	); err != nil {
		return fmt.Errorf("outbox: insert event: %w", err)
	}
	return nil
}
