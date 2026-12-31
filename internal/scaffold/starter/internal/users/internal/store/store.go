// Package store implements users persistence with pgx.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/events"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/domain"
	"github.com/JakeWritesCode/framework/outbox"
	"github.com/JakeWritesCode/framework/telemetry"
)

// Store reads and writes users data in PostgreSQL.
type Store struct {
	pool   *pgxpool.Pool
	outbox outbox.Config
	jobs   jobInserter
}

// New creates a users store over the host pool.
func New(pool *pgxpool.Pool, configs ...outbox.Config) *Store {
	cfg := outbox.Config{}
	if len(configs) > 0 {
		cfg = configs[0]
	}
	normalized, err := outbox.Normalize(cfg)
	if err != nil {
		normalized, _ = outbox.Normalize(outbox.Config{})
	}
	return &Store{pool: pool, outbox: normalized}
}

// Profile loads a profile by local user ID.
func (s *Store) Profile(ctx context.Context, userID string) (domain.Profile, error) {
	var profile domain.Profile
	err := s.pool.QueryRow(
		ctx,
		`SELECT id::text, display_name
		 FROM profiles
		 WHERE id = $1::uuid`,
		userID,
	).Scan(&profile.ID, &profile.DisplayName)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Profile{}, fmt.Errorf("profile: %w", domain.ErrProfileNotFound)
	}
	if err != nil {
		return domain.Profile{}, fmt.Errorf("query profile: %w", err)
	}
	return profile, nil
}

// UpdateProfile replaces the display name and returns the persisted profile.
func (s *Store) UpdateProfile(ctx context.Context, userID string, displayName string) (domain.Profile, error) {
	var profile domain.Profile
	err := s.pool.QueryRow(
		ctx,
		`UPDATE profiles
		 SET display_name = $2, updated_at = now()
		 WHERE id = $1::uuid
		 RETURNING id::text, display_name`,
		userID,
		displayName,
	).Scan(&profile.ID, &profile.DisplayName)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Profile{}, fmt.Errorf("profile: %w", domain.ErrProfileNotFound)
	}
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			switch pgErr.Code {
			case "23505", "23P01", "40001", "40P01":
				return domain.Profile{}, fmt.Errorf("update profile: %w", domain.ErrConflict)
			}
		}
		return domain.Profile{}, fmt.Errorf("update profile: %w", err)
	}
	return profile, nil
}

// DeleteAccount atomically blocks the identity binding, removes the profile and
// inserts one users.deleted.v1 outbox event.
func (s *Store) DeleteAccount(ctx context.Context, userID string, fact events.UserDeletedV1) error {
	if strings.TrimSpace(userID) == "" || fact.UserID != userID {
		return errors.New("delete account: incomplete deletion fact")
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(
			ctx,
			`UPDATE identity_bindings
			 SET blocked_at = COALESCE(blocked_at, now()),
			     session_version = session_version + 1
			 WHERE user_id = $1::uuid`,
			userID,
		)
		if err != nil {
			return fmt.Errorf("block identity binding: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("delete account: %w", domain.ErrProfileNotFound)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM user_exports WHERE user_id = $1::uuid", userID); err != nil {
			return fmt.Errorf("delete account exports: %w", err)
		}
		tag, err = tx.Exec(ctx, "DELETE FROM profiles WHERE id = $1::uuid", userID)
		if err != nil {
			return fmt.Errorf("delete profile: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("delete account: %w", domain.ErrProfileNotFound)
		}
		envelope, err := outbox.NewEnvelope(
			events.UserDeletedV1Type,
			fact,
			time.Now().UTC(),
			telemetry.RequestIDFromContext(ctx),
		)
		if err != nil {
			return fmt.Errorf("create deletion event: %w", err)
		}
		if err := outbox.Insert(ctx, tx, s.outbox, envelope); err != nil {
			return fmt.Errorf("insert deletion event: %w", err)
		}
		return nil
	})
}
