// Package store implements users persistence with pgx.
package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
)

// Store reads and writes users data in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// New creates a users store over the host pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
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
