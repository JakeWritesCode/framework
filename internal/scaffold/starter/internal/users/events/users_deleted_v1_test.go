package events

import (
	_ "embed"
	"encoding/json"
	"testing"
	"time"

	"github.com/JakeWritesCode/framework/outbox"
)

//go:embed testdata/users_deleted_v1.json
var userDeletedV1Fixture []byte

func TestUserDeletedV1FixtureCompatibility(t *testing.T) {
	var envelope outbox.Envelope
	if err := json.Unmarshal(userDeletedV1Fixture, &envelope); err != nil {
		t.Fatalf("decode users.deleted.v1 fixture: %v", err)
	}
	if envelope.Type != UserDeletedV1Type {
		t.Fatalf("fixture type = %q, want %q", envelope.Type, UserDeletedV1Type)
	}
	if envelope.ID != "00000000-0000-4000-8000-000000000001" {
		t.Fatalf("fixture id = %q", envelope.ID)
	}
	if envelope.CorrelationID != "fixture-correlation-id" {
		t.Fatalf("fixture correlation_id = %q", envelope.CorrelationID)
	}
	wantTime, _ := time.Parse(time.RFC3339, "2026-12-30T12:00:00Z")
	if !envelope.OccurredAt.Equal(wantTime) {
		t.Fatalf("fixture occurred_at = %s, want %s", envelope.OccurredAt, wantTime)
	}
	var payload UserDeletedV1
	if err := json.Unmarshal(envelope.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if payload.UserID != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("payload user_id = %q", payload.UserID)
	}

	encoded, err := json.Marshal(UserDeletedV1{UserID: payload.UserID})
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	if string(encoded) != `{"user_id":"11111111-1111-4111-8111-111111111111"}` {
		t.Fatalf("encoded payload = %s", encoded)
	}
}
