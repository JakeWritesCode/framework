// Package identity describes the authenticated caller passed to domain use cases.
package identity

import (
	"context"
	"errors"
)

// ErrNoActor means a protected operation ran without an authenticated actor.
var ErrNoActor = errors.New("identity: no authenticated actor")

// Actor is a verified caller. Domain code receives it explicitly rather than
// reading credentials or services from the context.
type Actor struct {
	UserID string
}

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
