// Package identity describes the authenticated caller passed to domain use cases.
package identity

// Actor is a verified caller. Domain code receives it explicitly rather than
// reading credentials or services from the context.
type Actor struct {
	UserID string
}
