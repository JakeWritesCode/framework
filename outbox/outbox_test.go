package outbox

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNormalizeConfigModesAndRetention(t *testing.T) {
	pending, err := Normalize(Config{})
	if err != nil {
		t.Fatalf("normalize defaults: %v", err)
	}
	if pending.Mode != ModePending || pending.LocalRetention <= 0 {
		t.Fatalf("default config = %+v", pending)
	}
	local, err := Normalize(Config{Mode: ModeLocalOnly, LocalRetention: time.Hour})
	if err != nil {
		t.Fatalf("normalize local-only: %v", err)
	}
	if local.Mode != ModeLocalOnly || local.LocalRetention != time.Hour {
		t.Fatalf("local-only config = %+v", local)
	}
	if _, err := Normalize(Config{Mode: "broker?!"}); err == nil {
		t.Fatal("unknown outbox mode accepted")
	}
	if _, err := Normalize(Config{LocalRetention: -time.Second}); err == nil {
		t.Fatal("negative retention accepted")
	}
}

func TestNewEnvelopeBuildsValidUUIDAndJSON(t *testing.T) {
	at := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	envelope, err := NewEnvelope("users.deleted.v1", map[string]string{"user_id": "user-1"}, at, "corr-1")
	if err != nil {
		t.Fatalf("NewEnvelope error = %v", err)
	}
	if len(envelope.ID) != 36 || envelope.ID[14] != '4' {
		t.Fatalf("event id = %q, want UUID v4", envelope.ID)
	}
	if envelope.Type != "users.deleted.v1" || envelope.CorrelationID != "corr-1" || !envelope.OccurredAt.Equal(at) {
		t.Fatalf("envelope metadata = %+v", envelope)
	}
	if !json.Valid(envelope.Payload) || string(envelope.Payload) != `{"user_id":"user-1"}` {
		t.Fatalf("envelope payload = %s", envelope.Payload)
	}
}
