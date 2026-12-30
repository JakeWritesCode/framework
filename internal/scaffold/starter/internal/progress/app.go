// Package progress is an opt-in example subscriber that deletes local progress
// when a user is deleted in another app.
package progress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/internal/scaffold/starter/internal/users/events"
	"example.com/you/framework/outbox"
	"example.com/you/framework/rabbit"
)

// App owns progress rows and consumes users.deleted.v1 events.
type App struct {
	pool *pgxpool.Pool
}

// New creates the progress example over pool.
func New(pool *pgxpool.Pool) (*App, error) {
	if pool == nil {
		return nil, errors.New("progress: nil pool")
	}
	return &App{pool: pool}, nil
}

// DeleteForUser removes one user's progress idempotently in a transaction.
func (a *App) DeleteForUser(ctx context.Context, userID string) error {
	if strings.TrimSpace(userID) == "" {
		return errors.New("progress: user ID is required")
	}
	err := pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM progress WHERE user_id = $1::uuid", userID); err != nil {
			return fmt.Errorf("delete progress: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("progress: delete for user: %w", err)
	}
	return nil
}

// HandleUserDeleted decodes and applies one users.deleted.v1 envelope.
func (a *App) HandleUserDeleted(ctx context.Context, envelope outbox.Envelope) error {
	if envelope.Type != events.UserDeletedV1Type {
		return fmt.Errorf("progress: unexpected event type %q", envelope.Type)
	}
	var payload events.UserDeletedV1
	if err := json.Unmarshal(envelope.Payload, &payload); err != nil {
		return fmt.Errorf("progress: decode users.deleted.v1: %w", err)
	}
	if strings.TrimSpace(payload.UserID) == "" {
		return errors.New("progress: users.deleted.v1 has no user_id")
	}
	return a.DeleteForUser(ctx, payload.UserID)
}

// Run consumes users.deleted.v1 events until ctx is cancelled.
func (a *App) Run(ctx context.Context, cfg rabbit.ConsumerConfig) error {
	if strings.TrimSpace(cfg.Queue) == "" {
		cfg.Queue = "progress.users.deleted"
	}
	if len(cfg.RoutingKeys) == 0 {
		cfg.RoutingKeys = []string{events.UserDeletedV1Type}
	}
	consumer, err := rabbit.NewConsumer(ctx, cfg, a.HandleUserDeleted)
	if err != nil {
		return fmt.Errorf("progress: create consumer: %w", err)
	}
	return consumer.Run(ctx)
}
