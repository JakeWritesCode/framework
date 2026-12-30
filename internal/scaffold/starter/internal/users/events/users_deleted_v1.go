// Package events defines the public versioned event contracts produced by users.
package events

// UserDeletedV1Type is the durable topic event type for account deletion.
const UserDeletedV1Type = "users.deleted.v1"

// UserDeletedV1 is the payload for users.deleted.v1. Its only field is the
// opaque local user ID.
type UserDeletedV1 struct {
	UserID string `json:"user_id"`
}
