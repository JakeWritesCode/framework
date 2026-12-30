// Package domain contains the users use cases, values and policies.
package domain

import (
	"context"
	"errors"
	"fmt"

	"example.com/you/framework/identity"
)

// ErrProfileNotFound means the actor has no active profile in this project.
var ErrProfileNotFound = errors.New("profile not found")

// Profile is the project's local account view.
type Profile struct {
	ID          string
	DisplayName string
}

// ProfileReader loads a profile by local user ID.
type ProfileReader interface {
	Profile(ctx context.Context, userID string) (Profile, error)
}

// Service implements the users use cases.
type Service struct {
	profiles ProfileReader
	accounts AccountRepository
	policy   OnboardingPolicy
}

// New creates a users domain service.
func New(profiles ProfileReader, accounts AccountRepository, policy OnboardingPolicy) *Service {
	return &Service{profiles: profiles, accounts: accounts, policy: policy}
}

// Me returns the profile belonging to the authenticated actor.
func (s *Service) Me(ctx context.Context, actor identity.Actor) (Profile, error) {
	profile, err := s.profiles.Profile(ctx, actor.UserID)
	if err != nil {
		return Profile{}, fmt.Errorf("users: me: %w", err)
	}
	return profile, nil
}
