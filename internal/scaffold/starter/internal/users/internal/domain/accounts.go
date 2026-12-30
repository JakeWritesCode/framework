package domain

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"example.com/you/framework/identity"
)

// AccountRepository persists local profiles and identity bindings.
type AccountRepository interface {
	EnsureAccount(ctx context.Context, external identity.ExternalIdentity) (identity.Account, error)
	ActiveSession(ctx context.Context, userID string, sessionVersion int64) (bool, error)
	ActiveAccount(ctx context.Context, issuer, subject string) (identity.Account, error)
	DisableAccount(ctx context.Context, userID string) error
	ReactivateAccount(ctx context.Context, userID string) error
}

// OnboardingPolicy decides whether a verified provider identity may onboard.
type OnboardingPolicy interface {
	AllowOnboarding(ctx context.Context, external identity.ExternalIdentity) error
}

// Policy is the editable default project account policy.
type Policy struct{}

// NewPolicy returns the starter's onboarding policy.
func NewPolicy() Policy {
	return Policy{}
}

// AllowOnboarding admits verified provider identities into the local account directory.
func (Policy) AllowOnboarding(context.Context, identity.ExternalIdentity) error {
	return nil
}

// EnsureAccount applies the onboarding policy and creates or resolves one local account.
func (s *Service) EnsureAccount(ctx context.Context, external identity.ExternalIdentity) (identity.Account, error) {
	if strings.TrimSpace(external.Issuer) == "" || strings.TrimSpace(external.Subject) == "" {
		return identity.Account{}, errors.New("users: external identity is incomplete")
	}
	if s.policy != nil {
		if err := s.policy.AllowOnboarding(ctx, external); err != nil {
			return identity.Account{}, fmt.Errorf("users: onboarding policy: %w", err)
		}
	}
	account, err := s.accounts.EnsureAccount(ctx, external)
	if err != nil {
		return identity.Account{}, fmt.Errorf("users: ensure account: %w", err)
	}
	return account, nil
}

// ActiveSession checks that a browser session's account and version are active.
func (s *Service) ActiveSession(ctx context.Context, userID string, sessionVersion int64) (bool, error) {
	active, err := s.accounts.ActiveSession(ctx, userID, sessionVersion)
	if err != nil {
		return false, fmt.Errorf("users: active session: %w", err)
	}
	return active, nil
}

// ActiveAccount resolves an existing unblocked local account without creating one.
func (s *Service) ActiveAccount(
	ctx context.Context,
	issuer string,
	subject string,
) (identity.Account, error) {
	if strings.TrimSpace(issuer) == "" || strings.TrimSpace(subject) == "" {
		return identity.Account{}, identity.ErrAccountNotActive
	}
	account, err := s.accounts.ActiveAccount(ctx, issuer, subject)
	if err != nil {
		return identity.Account{}, fmt.Errorf("users: active account: %w", err)
	}
	return account, nil
}

// DisableAccount blocks the account binding and increments its session version.
func (s *Service) DisableAccount(ctx context.Context, actor identity.Actor) error {
	if err := s.accounts.DisableAccount(ctx, actor.UserID); err != nil {
		return fmt.Errorf("users: disable account: %w", err)
	}
	return nil
}

// ReactivateAccount clears the block while preserving the incremented session version.
func (s *Service) ReactivateAccount(ctx context.Context, actor identity.Actor) error {
	if err := s.accounts.ReactivateAccount(ctx, actor.UserID); err != nil {
		return fmt.Errorf("users: reactivate account: %w", err)
	}
	return nil
}
