package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/telemetry"
)

// PublishFunc is the adapter boundary for delivering one outbox envelope.
type PublishFunc func(ctx context.Context, envelope Envelope) error

// ErrEventNotFound means no outbox row exists for the requested event ID.
var ErrEventNotFound = errors.New("outbox: event not found")

// ErrEventNotReplayable means the row status cannot be replayed.
var ErrEventNotReplayable = errors.New("outbox: event is not replayable")

// RelayConfig configures one relay worker.
type RelayConfig struct {
	WorkerID         string
	BatchSize        int
	LeaseDuration    time.Duration
	PublishTimeout   time.Duration
	BaseBackoff      time.Duration
	MaxBackoff       time.Duration
	MaxAttempts      int
	IntervalDuration time.Duration
	Now              func() time.Time
}

// Relay claims pending outbox events, publishes them and records outcomes.
type Relay struct {
	pool    *pgxpool.Pool
	cfg     RelayConfig
	logger  *slog.Logger
	metrics *telemetry.OutboxMetrics
	now     func() time.Time
}

// PassResult summarizes one relay pass.
type PassResult struct {
	Claimed   int
	Sent      int
	Retried   int
	Failed    int
	LeaseLost int
	Expired   int
}

// NewRelay creates a relay over pool.
func NewRelay(
	pool *pgxpool.Pool,
	cfg Config,
	logger *slog.Logger,
	metrics *telemetry.OutboxMetrics,
) (*Relay, error) {
	if pool == nil {
		return nil, errors.New("outbox: nil pool")
	}
	relayCfg, err := RelayConfigFrom(cfg)
	if err != nil {
		return nil, err
	}
	return newRelay(pool, relayCfg, logger, metrics), nil
}

// newRelay creates a relay with explicit relay settings; tests use this to
// inject a deterministic clock and worker ID.
func newRelay(
	pool *pgxpool.Pool,
	cfg RelayConfig,
	logger *slog.Logger,
	metrics *telemetry.OutboxMetrics,
) *Relay {
	if cfg.WorkerID == "" {
		cfg.WorkerID = "outbox"
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Relay{pool: pool, cfg: cfg, logger: logger, metrics: metrics, now: cfg.Now}
}

// Pass expires retained local-only rows, claims one due batch, publishes each
// event outside the claim transaction and records retry/terminal outcomes.
func (r *Relay) Pass(ctx context.Context, publish PublishFunc) (PassResult, error) {
	now := r.now().UTC()
	var result PassResult

	tag, err := r.pool.Exec(
		ctx,
		`DELETE FROM outbox_events
		 WHERE status = 'local_only' AND expires_at IS NOT NULL AND expires_at <= $1`,
		now,
	)
	if err != nil {
		return result, fmt.Errorf("outbox: expire local-only rows: %w", err)
	}
	result.Expired = int(tag.RowsAffected())

	if publish != nil {
		deliveries, err := r.claim(ctx, now)
		if err != nil {
			return result, err
		}
		result.Claimed = len(deliveries)
		for _, delivery := range deliveries {
			r.deliver(ctx, publish, delivery, &result)
		}
	}
	if err := r.observeQueue(ctx, now); err != nil {
		return result, err
	}
	return result, nil
}

type delivery struct {
	id            string
	eventType     string
	payload       json.RawMessage
	correlationID string
	occurredAt    time.Time
	attempt       int
	leaseOwner    string
}

func (r *Relay) claim(ctx context.Context, now time.Time) ([]delivery, error) {
	token, err := newUUID()
	if err != nil {
		return nil, err
	}
	leaseOwner := r.cfg.WorkerID + ":" + token
	leaseExpires := now.Add(r.cfg.LeaseDuration)
	var deliveries []delivery
	err = executeTransaction(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(
			ctx,
			`WITH due AS (
				SELECT id
				FROM outbox_events
				WHERE status = 'pending'
				  AND available_at <= $1
				  AND (lease_expires_at IS NULL OR lease_expires_at <= $1)
				ORDER BY occurred_at, id
				FOR UPDATE SKIP LOCKED
				LIMIT $2
			)
			UPDATE outbox_events AS e
			SET attempts = e.attempts + 1,
			    lease_owner = $3,
			    lease_expires_at = $4
			FROM due
			WHERE e.id = due.id
			RETURNING e.id::text, e.type, e.payload::text, e.correlation_id, e.occurred_at, e.attempts, e.lease_owner`,
			now,
			r.cfg.BatchSize,
			leaseOwner,
			leaseExpires,
		)
		if err != nil {
			return fmt.Errorf("claim outbox events: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var item delivery
			if err := rows.Scan(
				&item.id,
				&item.eventType,
				&item.payload,
				&item.correlationID,
				&item.occurredAt,
				&item.attempt,
				&item.leaseOwner,
			); err != nil {
				return fmt.Errorf("scan claimed outbox event: %w", err)
			}
			deliveries = append(deliveries, item)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("iterate claimed outbox events: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("outbox: claim due events: %w", err)
	}
	return deliveries, nil
}

func executeTransaction(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	if pool == nil {
		return errors.New("outbox: nil pool")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Relay) deliver(
	ctx context.Context,
	publish PublishFunc,
	item delivery,
	result *PassResult,
) {
	envelope := Envelope{
		ID:            item.id,
		Type:          item.eventType,
		OccurredAt:    item.occurredAt.UTC(),
		CorrelationID: item.correlationID,
		Payload:       item.payload,
	}
	start := time.Now()
	attemptCtx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	publishErr := publish(attemptCtx, envelope)
	cancel()
	duration := time.Since(start)
	outcome := "sent"
	errorClass := ""

	if publishErr != nil {
		outcome = "retry"
		errorClass = "publish_failed"
		terminal := item.attempt >= r.cfg.MaxAttempts
		if terminal {
			outcome = "failed"
		}
		updated, err := r.recordFailure(ctx, item, terminal)
		if err != nil {
			r.logCompletion(envelope, item.attempt, "error", "state_update_failed", duration)
			r.observePublish(item.eventType, "state_update_failed", duration)
			result.LeaseLost++
			return
		}
		if !updated {
			r.logCompletion(envelope, item.attempt, "error", "lease_lost", duration)
			r.observePublish(item.eventType, "lease_lost", duration)
			result.LeaseLost++
			return
		}
		if terminal {
			result.Failed++
		} else {
			result.Retried++
		}
		r.logCompletion(envelope, item.attempt, "error", errorClass, duration)
		r.observePublish(item.eventType, outcome, duration)
		return
	}

	updated, err := r.markSent(ctx, item)
	if err != nil {
		r.logCompletion(envelope, item.attempt, "error", "state_update_failed", duration)
		r.observePublish(item.eventType, "state_update_failed", duration)
		result.LeaseLost++
		return
	}
	if !updated {
		r.logCompletion(envelope, item.attempt, "error", "lease_lost", duration)
		r.observePublish(item.eventType, "lease_lost", duration)
		result.LeaseLost++
		return
	}
	result.Sent++
	r.logCompletion(envelope, item.attempt, "ok", "", duration)
	r.observePublish(item.eventType, outcome, duration)
}

func (r *Relay) markSent(ctx context.Context, item delivery) (bool, error) {
	now := r.now().UTC()
	tag, err := r.pool.Exec(
		ctx,
		`UPDATE outbox_events
		 SET status = 'sent',
		     sent_at = $4,
		     lease_owner = NULL,
		     lease_expires_at = NULL,
		     last_error = NULL
		 WHERE id = $1::uuid
		   AND status = 'pending'
		   AND lease_owner = $2
		   AND lease_expires_at > $3`,
		item.id,
		item.leaseOwner,
		now,
		now,
	)
	if err != nil {
		return false, fmt.Errorf("mark outbox event sent: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Relay) recordFailure(ctx context.Context, item delivery, terminal bool) (bool, error) {
	now := r.now().UTC()
	availableAt := now
	if !terminal {
		availableAt = now.Add(r.backoff(item.attempt))
	}
	status := "pending"
	if terminal {
		status = "failed"
	}
	tag, err := r.pool.Exec(
		ctx,
		`UPDATE outbox_events
		 SET status = $4::outbox_status,
		     available_at = $5,
		     lease_owner = NULL,
		     lease_expires_at = NULL,
		     last_error = 'publish_failed'
		 WHERE id = $1::uuid
		   AND status = 'pending'
		   AND lease_owner = $2
		   AND lease_expires_at > $3`,
		item.id,
		item.leaseOwner,
		now,
		status,
		availableAt,
	)
	if err != nil {
		return false, fmt.Errorf("record outbox failure: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *Relay) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := r.cfg.BaseBackoff
	for i := 1; i < attempt; i++ {
		if delay >= r.cfg.MaxBackoff/2 {
			return r.cfg.MaxBackoff
		}
		delay *= 2
	}
	if delay > r.cfg.MaxBackoff {
		return r.cfg.MaxBackoff
	}
	return delay
}

func (r *Relay) observeQueue(ctx context.Context, now time.Time) error {
	var pending, failed int64
	var oldestSeconds float64
	if err := r.pool.QueryRow(
		ctx,
		`SELECT
			(SELECT count(*) FROM outbox_events WHERE status = 'pending'),
			(SELECT count(*) FROM outbox_events WHERE status = 'failed'),
			COALESCE((
				SELECT GREATEST(0, EXTRACT(EPOCH FROM ($1::timestamptz - MIN(occurred_at))))
				FROM outbox_events
				WHERE status = 'pending'
			), 0)`,
		now,
	).Scan(&pending, &failed, &oldestSeconds); err != nil {
		return fmt.Errorf("outbox: observe queue: %w", err)
	}
	if r.metrics != nil {
		r.metrics.ObserveQueue(pending, failed, time.Duration(oldestSeconds*float64(time.Second)))
	}
	return nil
}

func (r *Relay) logCompletion(
	envelope Envelope,
	attempt int,
	outcome string,
	errorClass string,
	duration time.Duration,
) {
	if r.logger == nil {
		return
	}
	attrs := []any{
		"request_id", envelope.CorrelationID,
		"correlation_id", envelope.CorrelationID,
		"operation", "outbox.publish",
		"event_id", envelope.ID,
		"event_type", envelope.Type,
		"attempt", attempt,
		"outcome", outcome,
		"duration_ms", float64(duration) / float64(time.Millisecond),
	}
	if errorClass != "" {
		attrs = append(attrs, "error_class", errorClass)
	}
	r.logger.Info("outbox delivery completed", attrs...)
}

func (r *Relay) observePublish(eventType, outcome string, duration time.Duration) {
	if r.metrics != nil {
		r.metrics.ObservePublish(eventType, outcome, duration)
	}
}

// Run schedules Pass under ctx until cancellation.
func (r *Relay) Run(ctx context.Context, publish PublishFunc) {
	ticker := time.NewTicker(r.cfg.Interval())
	defer ticker.Stop()
	for {
		if _, err := r.Pass(ctx, publish); err != nil && ctx.Err() == nil && r.logger != nil {
			r.logger.Warn("outbox relay pass failed", "app", "outbox", "error_class", "relay_pass_failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Interval returns the configured relay polling interval.
func (c RelayConfig) Interval() time.Duration {
	if c.IntervalDuration <= 0 {
		return time.Second
	}
	return c.IntervalDuration
}

// Replay resets a failed or sent event to pending with its original ID.
func (r *Relay) Replay(ctx context.Context, eventID string) error {
	now := r.now().UTC()
	tag, err := r.pool.Exec(
		ctx,
		`UPDATE outbox_events
		 SET status = 'pending',
		     attempts = 0,
		     available_at = $2,
		     lease_owner = NULL,
		     lease_expires_at = NULL,
		     last_error = NULL,
		     sent_at = NULL
		 WHERE id = $1::uuid AND status IN ('failed', 'sent')`,
		eventID,
		now,
	)
	if err != nil {
		return fmt.Errorf("outbox: replay event: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var status string
	err = r.pool.QueryRow(ctx, "SELECT status::text FROM outbox_events WHERE id = $1::uuid", eventID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrEventNotFound
	}
	if err != nil {
		return fmt.Errorf("outbox: read event status: %w", err)
	}
	return fmt.Errorf("%w: %s", ErrEventNotReplayable, status)
}
