// Package domain contains the users use cases, values and policies.
package domain

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/JakeWritesCode/framework/identity"
)

// Stable domain errors mapped to HTTP problems at the boundary.
var (
	ErrProfileNotFound = errors.New("profile not found")
	ErrConflict        = errors.New("profile conflict")
	ErrValidation      = errors.New("profile validation failed")
)

// FieldError points at one invalid domain field.
type FieldError struct {
	Pointer string
	Detail  string
}

// ValidationError carries one or more domain validation failures.
type ValidationError struct {
	Fields []FieldError
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s: %d invalid field(s)", ErrValidation, len(e.Fields))
}

// Unwrap allows errors.Is(err, ErrValidation).
func (e *ValidationError) Unwrap() error { return ErrValidation }

// Profile is the project's local account view.
type Profile struct {
	ID          string
	DisplayName string
}

// ProfileReader loads a profile by local user ID.
type ProfileReader interface {
	Profile(ctx context.Context, userID string) (Profile, error)
}

// ProfileRepository reads and updates profiles by local user ID.
type ProfileRepository interface {
	ProfileReader
	UpdateProfile(ctx context.Context, userID string, displayName string) (Profile, error)
}

// Service implements the users use cases.
type Service struct {
	profiles       ProfileRepository
	accounts       AccountRepository
	exports        ExportRepository
	policy         OnboardingPolicy
	deletionPolicy DeletionPolicy
}

// New creates a users domain service.
func New(
	profiles ProfileRepository,
	accounts AccountRepository,
	exports ExportRepository,
	policy OnboardingPolicy,
) *Service {
	deletionPolicy, _ := policy.(DeletionPolicy)
	return &Service{
		profiles:       profiles,
		accounts:       accounts,
		exports:        exports,
		policy:         policy,
		deletionPolicy: deletionPolicy,
	}
}

// Me returns the profile belonging to the authenticated actor.
func (s *Service) Me(ctx context.Context, actor identity.Actor) (Profile, error) {
	profile, err := s.profiles.Profile(ctx, actor.UserID)
	if err != nil {
		return Profile{}, fmt.Errorf("users: me: %w", err)
	}
	return profile, nil
}

// UpdateMe validates and persists a new display name for the authenticated actor.
func (s *Service) UpdateMe(ctx context.Context, actor identity.Actor, displayName string) (Profile, error) {
	name, err := validateDisplayName(displayName)
	if err != nil {
		return Profile{}, err
	}
	profile, err := s.profiles.UpdateProfile(ctx, actor.UserID, name)
	if err != nil {
		return Profile{}, fmt.Errorf("users: update me: %w", err)
	}
	return profile, nil
}

func validateDisplayName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	var fields []FieldError
	if name == "" {
		fields = append(fields, FieldError{
			Pointer: "/name",
			Detail:  "Name must not be blank.",
		})
	}
	if utf8.RuneCountInString(name) > 200 {
		fields = append(fields, FieldError{
			Pointer: "/name",
			Detail:  "Name must be at most 200 characters.",
		})
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			fields = append(fields, FieldError{
				Pointer: "/name",
				Detail:  "Name must not contain control characters.",
			})
			break
		}
	}
	if len(fields) > 0 {
		return "", &ValidationError{Fields: fields}
	}
	return name, nil
}
