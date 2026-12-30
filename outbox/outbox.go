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

// Mode controls how new outbox rows are persisted.
type Mode string

const (
	// ModePending starts rows pending for later delivery.
	ModePending Mode = "pending"
	// ModeLocalOnly marks rows local-only with a bounded retention period.
	ModeLocalOnly Mode = "local_only"
)

const defaultLocalRetention = 7 * 24 * time.Hour

// Config configures outbox row status and local-only retention.
type Config struct {
	Mode           Mode
	LocalRetention time.Duration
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
	return cfg, nil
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
			(id, type, payload, correlation_id, occurred_at, status, expires_at)
		 VALUES ($1::uuid, $2, $3::jsonb, $4, $5, $6, $7)`,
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
