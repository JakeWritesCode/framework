package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/JakeWritesCode/framework/identity"
)

var errAccountMissing = errors.New("account binding not found")

// EnsureAccount returns the active local account for external, settling
// concurrent first logins with the unique (issuer, subject) constraint.
func (s *Store) EnsureAccount(ctx context.Context, external identity.ExternalIdentity) (identity.Account, error) {
	account, err := s.accountByBinding(ctx, external.Issuer, external.Subject)
	if err == nil {
		return account, nil
	}
	if !errors.Is(err, errAccountMissing) {
		return identity.Account{}, err
	}

	var created identity.Account
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var userID string
		if err := tx.QueryRow(
			ctx,
			"INSERT INTO profiles (display_name) VALUES ($1) RETURNING id::text",
			strings.TrimSpace(external.Name),
		).Scan(&userID); err != nil {
			return fmt.Errorf("insert profile: %w", err)
		}
		if _, err := tx.Exec(
			ctx,
			"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
			external.Issuer,
			external.Subject,
			userID,
		); err != nil {
			return fmt.Errorf("insert identity binding: %w", err)
		}
		created = identity.Account{UserID: userID, SessionVersion: 0}
		return nil
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.ConstraintName == "identity_bindings_issuer_subject_key" {
			return s.accountByBinding(ctx, external.Issuer, external.Subject)
		}
		return identity.Account{}, fmt.Errorf("create account: %w", err)
	}
	return created, nil
}

func (s *Store) accountByBinding(ctx context.Context, issuer, subject string) (identity.Account, error) {
	var account identity.Account
	var blocked bool
	err := s.pool.QueryRow(
		ctx,
		`SELECT COALESCE(user_id::text, ''), session_version, blocked_at IS NOT NULL
		 FROM identity_bindings
		 WHERE issuer = $1 AND subject = $2`,
		issuer,
		subject,
	).Scan(&account.UserID, &account.SessionVersion, &blocked)
	if errors.Is(err, pgx.ErrNoRows) {
		return identity.Account{}, errAccountMissing
	}
	if err != nil {
		return identity.Account{}, fmt.Errorf("query identity binding: %w", err)
	}
	if blocked || account.UserID == "" {
		return identity.Account{}, fmt.Errorf("account binding: %w", identity.ErrAccountBlocked)
	}
	return account, nil
}

// ActiveSession reports whether the binding is unblocked and matches version.
func (s *Store) ActiveSession(ctx context.Context, userID string, sessionVersion int64) (bool, error) {
	var active bool
	err := s.pool.QueryRow(
		ctx,
		`SELECT EXISTS (
			SELECT 1
			FROM identity_bindings b
			JOIN profiles p ON p.id = b.user_id
			WHERE b.user_id = $1::uuid
			  AND b.session_version = $2
			  AND b.blocked_at IS NULL
		)`,
		userID,
		sessionVersion,
	).Scan(&active)
	if err != nil {
		return false, fmt.Errorf("query active session: %w", err)
	}
	return active, nil
}

// ActiveAccount resolves only an unblocked binding linked to a local profile.
func (s *Store) ActiveAccount(ctx context.Context, issuer, subject string) (identity.Account, error) {
	var account identity.Account
	err := s.pool.QueryRow(
		ctx,
		`SELECT user_id::text, session_version
		 FROM identity_bindings
		 WHERE issuer = $1 AND subject = $2
		   AND user_id IS NOT NULL AND blocked_at IS NULL`,
		issuer,
		subject,
	).Scan(&account.UserID, &account.SessionVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return identity.Account{}, identity.ErrAccountNotActive
	}
	if err != nil {
		return identity.Account{}, fmt.Errorf("query active account: %w", err)
	}
	return account, nil
}

// DisableAccount blocks the binding and increments its session version once.
func (s *Store) DisableAccount(ctx context.Context, userID string) error {
	if _, err := s.pool.Exec(
		ctx,
		`UPDATE identity_bindings
		 SET blocked_at = now(), session_version = session_version + 1
		 WHERE user_id = $1::uuid AND blocked_at IS NULL`,
		userID,
	); err != nil {
		return fmt.Errorf("disable account binding: %w", err)
	}
	return nil
}

// ReactivateAccount clears blocked_at while preserving session_version.
func (s *Store) ReactivateAccount(ctx context.Context, userID string) error {
	if _, err := s.pool.Exec(
		ctx,
		`UPDATE identity_bindings
		 SET blocked_at = NULL
		 WHERE user_id = $1::uuid AND blocked_at IS NOT NULL`,
		userID,
	); err != nil {
		return fmt.Errorf("reactivate account binding: %w", err)
	}
	return nil
}
