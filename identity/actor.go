// Package identity describes the authenticated caller passed to domain use cases.
package identity

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrNoActor means a protected operation ran without an authenticated actor.
var ErrNoActor = errors.New("identity: no authenticated actor")

// ErrInsufficientScope means a verified bearer token lacks an operation scope.
var ErrInsufficientScope = errors.New("identity: insufficient scope")

// CredentialKind identifies how a request authenticated.
type CredentialKind string

const (
	// CredentialSession is a browser SCS session cookie.
	CredentialSession CredentialKind = "session"
	// CredentialBearer is an OAuth access token.
	CredentialBearer CredentialKind = "bearer"
)

// Actor is a verified caller. Domain code receives it explicitly rather than
// reading credentials or services from the context.
type Actor struct {
	UserID     string
	Credential CredentialKind
	Scopes     []string
}

// HasScopes reports whether the actor grants every required scope.
func (a Actor) HasScopes(required []string) bool {
	for _, want := range required {
		found := false
		for _, granted := range a.Scopes {
			if granted == want {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// ScopeError reports missing bearer-token scopes without exposing token data.
type ScopeError struct {
	Required []string
}

func (e *ScopeError) Error() string {
	return fmt.Sprintf("%s: %s", ErrInsufficientScope, strings.Join(e.Required, " "))
}

// Unwrap allows errors.Is(err, ErrInsufficientScope).
func (e *ScopeError) Unwrap() error { return ErrInsufficientScope }

type actorKey struct{}

// WithActor stores a verified actor in ctx for credential middleware and
// transport handlers.
func WithActor(ctx context.Context, actor Actor) context.Context {
	return context.WithValue(ctx, actorKey{}, actor)
}

// FromContext extracts the verified actor placed by credential middleware.
func FromContext(ctx context.Context) (Actor, error) {
	actor, ok := ctx.Value(actorKey{}).(Actor)
	if !ok || actor.UserID == "" {
		return Actor{}, ErrNoActor
	}
	return actor, nil
}
