package outbox

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/JakeWritesCode/framework/apptest"
	"github.com/JakeWritesCode/framework/telemetry"
)

func withOutbox(t *testing.T, fn func(*pgxpool.Pool)) {
	t.Helper()
	base := filepath.Join("..", "internal", "scaffold", "starter", "internal", "db", "migrations")
	outboxSQL, err := os.ReadFile(filepath.Join(base, "00003_outbox.sql"))
	if err != nil {
		t.Fatalf("read outbox migration: %v", err)
	}
	retriesSQL, err := os.ReadFile(filepath.Join(base, "00005_outbox_transport_retries.sql"))
	if err != nil {
		t.Fatalf("read outbox transport migration: %v", err)
	}
	migrations := fstest.MapFS{
		"00003_outbox.sql":                   &fstest.MapFile{Data: outboxSQL},
		"00005_outbox_transport_retries.sql": &fstest.MapFile{Data: retriesSQL},
	}
	apptest.WithPostgres(t, fs.FS(migrations), func(db apptest.Postgres) {
		fn(db.Pool)
	})
}

func insertOutboxEvent(t *testing.T, pool *pgxpool.Pool, cfg Config, eventType string, occurredAt time.Time, correlationID string, payload any) Envelope {
	t.Helper()
	envelope, err := NewEnvelope(eventType, payload, occurredAt, correlationID)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	if err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		return Insert(context.Background(), tx, cfg, envelope)
	}); err != nil {
		t.Fatalf("insert outbox event: %v", err)
	}
	return envelope
}

func testRelay(
	pool *pgxpool.Pool,
	workerID string,
	current func() time.Time,
	mutate func(*RelayConfig),
) *Relay {
	cfg := RelayConfig{
		WorkerID:         workerID,
		BatchSize:        10,
		LeaseDuration:    time.Minute,
		PublishTimeout:   time.Second,
		BaseBackoff:      10 * time.Second,
		MaxBackoff:       time.Minute,
		MaxAttempts:      3,
		IntervalDuration: time.Second,
		Now:              current,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	return newRelay(pool, cfg, nil, nil)
}

type rowState struct {
	Status            string
	Attempts          int
	TransportAttempts int
	LeaseOwner        *string
	LastError         *string
	AvailableAt       time.Time
	ExpiresAt         *time.Time
	SentAt            *time.Time
	Payload           string
}

func readRow(t *testing.T, pool *pgxpool.Pool, id string) rowState {
	t.Helper()
	var state rowState
	if err := pool.QueryRow(
		context.Background(),
		`SELECT status::text, attempts, transport_attempts, lease_owner, last_error, available_at, expires_at, sent_at, payload::text
		 FROM outbox_events WHERE id = $1::uuid`,
		id,
	).Scan(
		&state.Status,
		&state.Attempts,
		&state.TransportAttempts,
		&state.LeaseOwner,
		&state.LastError,
		&state.AvailableAt,
		&state.ExpiresAt,
		&state.SentAt,
		&state.Payload,
	); err != nil {
		t.Fatalf("read outbox row: %v", err)
	}
	return state
}

func TestRelayDoesNotClaimCurrentLeaseTwice(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		current := func() time.Time { return now }
		envelope := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", now, "req-exclusive", map[string]string{"user_id": "user-1"})
		relayA := testRelay(pool, "worker-a", current, func(cfg *RelayConfig) {
			cfg.LeaseDuration = time.Minute
		})
		relayB := testRelay(pool, "worker-b", current, func(cfg *RelayConfig) {
			cfg.LeaseDuration = time.Minute
		})

		started := make(chan string, 1)
		release := make(chan struct{})
		resultA := make(chan PassResult, 1)
		errA := make(chan error, 1)
		go func() {
			result, err := relayA.Pass(context.Background(), func(_ context.Context, event Envelope) error {
				started <- event.ID
				<-release
				return nil
			})
			resultA <- result
			errA <- err
		}()

		select {
		case id := <-started:
			if id != envelope.ID {
				t.Fatalf("worker A published %q, want %q", id, envelope.ID)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("worker A did not start publishing")
		}

		bPublished := false
		resultB, err := relayB.Pass(context.Background(), func(context.Context, Envelope) error {
			bPublished = true
			return nil
		})
		if err != nil {
			t.Fatalf("worker B pass: %v", err)
		}
		if resultB.Claimed != 0 || bPublished {
			t.Fatalf("worker B claimed %d events/published=%v while lease active", resultB.Claimed, bPublished)
		}
		state := readRow(t, pool, envelope.ID)
		if state.Status != "pending" || state.LeaseOwner == nil {
			t.Fatalf("leased row state = %+v", state)
		}

		close(release)
		if err := <-errA; err != nil {
			t.Fatalf("worker A pass: %v", err)
		}
		if result := <-resultA; result.Sent != 1 {
			t.Fatalf("worker A result = %+v, want Sent=1", result)
		}
		state = readRow(t, pool, envelope.ID)
		if state.Status != "sent" || state.Attempts != 1 || state.LeaseOwner != nil || state.SentAt == nil {
			t.Fatalf("sent row state = %+v", state)
		}
	})
}

func TestRelayCrashAfterPublishRedeliversOriginalID(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		now := base
		current := func() time.Time { return now }
		envelope := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base, "req-crash", map[string]string{"user_id": "user-2"})
		relay := testRelay(pool, "worker-a", current, func(cfg *RelayConfig) {
			cfg.LeaseDuration = time.Minute
		})

		var firstPublished string
		result, err := relay.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			firstPublished = event.ID
			now = base.Add(2 * time.Minute) // lease expires while publish is in flight
			return nil
		})
		if err != nil {
			t.Fatalf("first relay pass: %v", err)
		}
		if firstPublished != envelope.ID {
			t.Fatalf("first published ID = %q, want %q", firstPublished, envelope.ID)
		}
		if result.LeaseLost != 1 || result.Sent != 0 {
			t.Fatalf("first pass result = %+v, want LeaseLost=1 Sent=0", result)
		}
		state := readRow(t, pool, envelope.ID)
		if state.Status != "pending" || state.SentAt != nil {
			t.Fatalf("stale worker marked sent: %+v", state)
		}

		var recoveredPublished string
		recovered, err := relay.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			recoveredPublished = event.ID
			return nil
		})
		if err != nil {
			t.Fatalf("recovery pass: %v", err)
		}
		if recovered.Sent != 1 || recoveredPublished != envelope.ID || recoveredPublished != firstPublished {
			t.Fatalf("recovery result=%+v published=%q first=%q want=%q", recovered, recoveredPublished, firstPublished, envelope.ID)
		}
		state = readRow(t, pool, envelope.ID)
		if state.Status != "sent" || state.Attempts != 2 || state.SentAt == nil {
			t.Fatalf("recovered row state = %+v", state)
		}
	})
}

func TestRelayFailureBackoffTerminalAndReplay(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		now := base
		current := func() time.Time { return now }
		envelope := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base, "req-retry", map[string]string{"user_id": "user-3"})
		relay := testRelay(pool, "worker-retry", current, func(cfg *RelayConfig) {
			cfg.BaseBackoff = 10 * time.Second
			cfg.MaxBackoff = 15 * time.Second
			cfg.MaxAttempts = 3
		})
		failure := func(context.Context, Envelope) error { return errors.New("broker unavailable") }

		result, err := relay.Pass(context.Background(), failure)
		if err != nil {
			t.Fatalf("failure pass 1: %v", err)
		}
		if result.Retried != 1 || result.Failed != 0 {
			t.Fatalf("pass 1 result = %+v", result)
		}
		state := readRow(t, pool, envelope.ID)
		if state.Status != "pending" || state.Attempts != 1 || state.LastError == nil || *state.LastError != "publish_failed" {
			t.Fatalf("pass 1 state = %+v", state)
		}
		if !state.AvailableAt.Equal(base.Add(10 * time.Second)) {
			t.Fatalf("pass 1 available_at = %s, want +10s", state.AvailableAt)
		}

		called := false
		result, err = relay.Pass(context.Background(), func(context.Context, Envelope) error {
			called = true
			return nil
		})
		if err != nil {
			t.Fatalf("not-due pass: %v", err)
		}
		if result.Claimed != 0 || called {
			t.Fatalf("not-due event was claimed/published: %+v called=%v", result, called)
		}

		now = base.Add(10 * time.Second)
		result, err = relay.Pass(context.Background(), failure)
		if err != nil {
			t.Fatalf("failure pass 2: %v", err)
		}
		if result.Retried != 1 {
			t.Fatalf("pass 2 result = %+v", result)
		}
		state = readRow(t, pool, envelope.ID)
		if state.Attempts != 2 || !state.AvailableAt.Equal(now.Add(15*time.Second)) {
			t.Fatalf("pass 2 state = %+v, want capped +15s", state)
		}

		now = now.Add(15 * time.Second)
		result, err = relay.Pass(context.Background(), failure)
		if err != nil {
			t.Fatalf("failure pass 3: %v", err)
		}
		if result.Failed != 1 {
			t.Fatalf("pass 3 result = %+v", result)
		}
		state = readRow(t, pool, envelope.ID)
		if state.Status != "failed" || state.Attempts != 3 || state.LeaseOwner != nil {
			t.Fatalf("terminal state = %+v", state)
		}

		result, err = relay.Pass(context.Background(), func(context.Context, Envelope) error {
			called = true
			return nil
		})
		if err != nil {
			t.Fatalf("failed row pass: %v", err)
		}
		if result.Claimed != 0 || called {
			t.Fatalf("terminal event was claimed: %+v", result)
		}

		if err := relay.Replay(context.Background(), envelope.ID); err != nil {
			t.Fatalf("replay: %v", err)
		}
		state = readRow(t, pool, envelope.ID)
		if state.Status != "pending" || state.Attempts != 0 || state.LastError != nil || state.SentAt != nil ||
			!state.AvailableAt.Equal(now) {
			t.Fatalf("replayed state = %+v", state)
		}

		var replayedID string
		result, err = relay.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			replayedID = event.ID
			return nil
		})
		if err != nil {
			t.Fatalf("replay pass: %v", err)
		}
		if result.Sent != 1 || replayedID != envelope.ID {
			t.Fatalf("replay result=%+v id=%q want=%q", result, replayedID, envelope.ID)
		}
		state = readRow(t, pool, envelope.ID)
		if state.Status != "sent" || state.Attempts != 1 || state.SentAt == nil {
			t.Fatalf("replayed sent state = %+v", state)
		}
	})
}

func TestRelayLocalOnlyNeverPublishesAndExpires(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		now := base
		current := func() time.Time { return now }
		localConfig := Config{Mode: ModeLocalOnly, LocalRetention: time.Hour}
		local := insertOutboxEvent(t, pool, localConfig, "users.deleted.v1", base, "req-local", map[string]string{"user_id": "local-user"})
		pending := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base, "req-pending", map[string]string{"user_id": "pending-user"})
		relay := testRelay(pool, "worker-retention", current, nil)

		var published []string
		now = base.Add(30 * time.Minute)
		result, err := relay.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			published = append(published, event.ID)
			return nil
		})
		if err != nil {
			t.Fatalf("first pass: %v", err)
		}
		if len(published) != 1 || published[0] != pending.ID || result.Expired != 0 {
			t.Fatalf("first pass result=%+v published=%v want only %q", result, published, pending.ID)
		}
		state := readRow(t, pool, local.ID)
		if state.Status != "local_only" || state.ExpiresAt == nil || !state.ExpiresAt.Equal(base.Add(time.Hour)) {
			t.Fatalf("local-only state = %+v", state)
		}
		if err := relay.Replay(context.Background(), local.ID); !errors.Is(err, ErrEventNotReplayable) {
			t.Fatalf("replay local-only error = %v, want ErrEventNotReplayable", err)
		}

		now = base.Add(2 * time.Hour)
		published = nil
		result, err = relay.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			published = append(published, event.ID)
			return nil
		})
		if err != nil {
			t.Fatalf("retention pass: %v", err)
		}
		if result.Expired != 1 || len(published) != 0 {
			t.Fatalf("retention result=%+v published=%v, want Expired=1 and no publishes", result, published)
		}
		if _, err := readRowErr(pool, local.ID); err == nil {
			t.Fatal("expired local-only row still exists")
		}
	})
}

func readRowErr(pool *pgxpool.Pool, id string) (string, error) {
	var status string
	err := pool.QueryRow(
		context.Background(),
		"SELECT status::text FROM outbox_events WHERE id = $1::uuid",
		id,
	).Scan(&status)
	return status, err
}

func TestRelayReportsBacklogAgeFailuresAndSafeLogs(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		now := base
		current := func() time.Time { return now }
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		metrics, err := telemetry.NewOutboxMetrics(registry)
		if err != nil {
			t.Fatalf("new outbox metrics: %v", err)
		}
		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		envelope := insertOutboxEvent(
			t, pool, Config{}, "users.deleted.v1", base, "req-metrics",
			map[string]string{"user_id": "secret-user-id"},
		)
		relay := newRelay(pool, RelayConfig{
			WorkerID:       "worker-metrics",
			BatchSize:      10,
			LeaseDuration:  time.Minute,
			PublishTimeout: time.Second,
			BaseBackoff:    10 * time.Second,
			MaxBackoff:     time.Minute,
			MaxAttempts:    2,
			Now:            current,
		}, logger, metrics)
		failure := func(context.Context, Envelope) error { return errors.New("broker secret detail") }

		now = base.Add(30 * time.Second)
		if _, err := relay.Pass(context.Background(), failure); err != nil {
			t.Fatalf("metrics pass 1: %v", err)
		}
		if got := gaugeMetric(t, registry, "framework_outbox_pending"); got != 1 {
			t.Fatalf("pending gauge = %v, want 1", got)
		}
		if got := gaugeMetric(t, registry, "framework_outbox_oldest_pending_age_seconds"); got != 30 {
			t.Fatalf("oldest pending age = %v, want 30", got)
		}
		if got := gaugeMetric(t, registry, "framework_outbox_failed"); got != 0 {
			t.Fatalf("failed gauge after retry = %v, want 0", got)
		}
		if got := counterMetric(t, registry, "framework_outbox_publish_total", map[string]string{
			"event_type": "users.deleted.v1", "outcome": "retry",
		}); got != 1 {
			t.Fatalf("retry counter = %v, want 1", got)
		}
		rawLogs := logs.String()
		for _, want := range []string{
			`"event_id":"` + envelope.ID + `"`,
			`"correlation_id":"req-metrics"`,
			`"event_type":"users.deleted.v1"`,
			`"attempt":1`,
			`"outcome":"error"`,
			`"error_class":"publish_failed"`,
		} {
			if !strings.Contains(rawLogs, want) {
				t.Fatalf("delivery log missing %s: %s", want, rawLogs)
			}
		}
		for _, secret := range []string{"secret-user-id", "broker secret detail"} {
			if strings.Contains(rawLogs, secret) {
				t.Fatalf("delivery log leaked %q: %s", secret, rawLogs)
			}
		}

		now = now.Add(10 * time.Second)
		if _, err := relay.Pass(context.Background(), failure); err != nil {
			t.Fatalf("metrics pass 2: %v", err)
		}
		if got := gaugeMetric(t, registry, "framework_outbox_pending"); got != 0 {
			t.Fatalf("pending gauge after failure = %v, want 0", got)
		}
		if got := gaugeMetric(t, registry, "framework_outbox_failed"); got != 1 {
			t.Fatalf("failed gauge after terminal failure = %v, want 1", got)
		}
		if got := counterMetric(t, registry, "framework_outbox_publish_total", map[string]string{
			"event_type": "users.deleted.v1", "outcome": "failed",
		}); got != 1 {
			t.Fatalf("failed counter = %v, want 1", got)
		}
	})
}

func gaugeMetric(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metric.GetGauge() != nil {
				return metric.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("gauge %s not found", name)
	return 0
}

func counterMetric(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metricHasLabels(metric, labels) && metric.GetCounter() != nil {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func metricHasLabels(metric *dto.Metric, labels map[string]string) bool {
	found := make(map[string]string, len(metric.GetLabel()))
	for _, pair := range metric.GetLabel() {
		found[pair.GetName()] = pair.GetValue()
	}
	for name, want := range labels {
		if found[name] != want {
			return false
		}
	}
	return true
}

func TestRelayTransientOutageKeepsEventAttemptBudget(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		now := base
		current := func() time.Time { return now }
		envelope := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base, "req-outage", map[string]string{"user_id": "user-outage"})
		relay := testRelay(pool, "worker-outage", current, func(cfg *RelayConfig) {
			cfg.BaseBackoff = 10 * time.Second
			cfg.MaxBackoff = 25 * time.Second
			cfg.MaxAttempts = 2
		})
		transportFailure := func(context.Context, Envelope) error {
			return Transient(errors.New("broker connection refused"))
		}
		wantBackoff := []time.Duration{10 * time.Second, 20 * time.Second, 25 * time.Second, 25 * time.Second, 25 * time.Second}
		for index, want := range wantBackoff {
			result, err := relay.Pass(context.Background(), transportFailure)
			if err != nil {
				t.Fatalf("outage pass %d: %v", index+1, err)
			}
			if result.Retried != 1 || result.Failed != 0 || result.Sent != 0 {
				t.Fatalf("outage pass %d result = %+v, want Retried=1", index+1, result)
			}
			state := readRow(t, pool, envelope.ID)
			if state.Status != "pending" || state.Attempts != 0 || state.TransportAttempts != index+1 {
				t.Fatalf("outage pass %d state = %+v", index+1, state)
			}
			if state.LastError == nil || *state.LastError != "transport_unavailable" {
				t.Fatalf("outage pass %d last_error = %v", index+1, state.LastError)
			}
			if !state.AvailableAt.Equal(now.Add(want)) {
				t.Fatalf("outage pass %d available_at = %s, want %s", index+1, state.AvailableAt, now.Add(want))
			}
			now = state.AvailableAt
		}
		var sentID string
		result, err := relay.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			sentID = event.ID
			return nil
		})
		if err != nil {
			t.Fatalf("recovery pass: %v", err)
		}
		if result.Sent != 1 || sentID != envelope.ID {
			t.Fatalf("recovery result=%+v id=%q want=%q", result, sentID, envelope.ID)
		}
		state := readRow(t, pool, envelope.ID)
		if state.Status != "sent" || state.Attempts != 1 || state.TransportAttempts != 0 {
			t.Fatalf("recovered state = %+v", state)
		}

		// Event-specific failures still consume their own bounded budget.
		eventEnvelope := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", now, "req-event-failure", map[string]string{"user_id": "user-event"})
		eventRelay := testRelay(pool, "worker-event", current, func(cfg *RelayConfig) {
			cfg.BaseBackoff = time.Second
			cfg.MaxBackoff = time.Second
			cfg.MaxAttempts = 2
		})
		for pass := 1; pass <= 2; pass++ {
			if _, err := eventRelay.Pass(context.Background(), func(context.Context, Envelope) error {
				return errors.New("unroutable event")
			}); err != nil {
				t.Fatalf("event failure pass %d: %v", pass, err)
			}
			now = now.Add(time.Second)
		}
		state = readRow(t, pool, eventEnvelope.ID)
		if state.Status != "failed" || state.Attempts != 2 {
			t.Fatalf("event-specific terminal state = %+v", state)
		}
	})
}

func TestRelayStaleWorkerStopsAndUntouchedRowsKeepAttempts(t *testing.T) {
	withOutbox(t, func(pool *pgxpool.Pool) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		now := base
		current := func() time.Time { return now }
		first := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base.Add(-2*time.Second), "req-stale-1", map[string]string{"user_id": "u1"})
		second := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base.Add(-time.Second), "req-stale-2", map[string]string{"user_id": "u2"})
		third := insertOutboxEvent(t, pool, Config{}, "users.deleted.v1", base, "req-stale-3", map[string]string{"user_id": "u3"})
		relayA := testRelay(pool, "worker-a", current, func(cfg *RelayConfig) {
			cfg.BatchSize = 3
			cfg.LeaseDuration = 30 * time.Second
			cfg.PublishTimeout = 10 * time.Second
		})
		relayB := testRelay(pool, "worker-b", current, func(cfg *RelayConfig) {
			cfg.BatchSize = 3
			cfg.LeaseDuration = 30 * time.Second
			cfg.PublishTimeout = 10 * time.Second
		})
		started := make(chan string, 1)
		release := make(chan struct{})
		resultA := make(chan PassResult, 1)
		errA := make(chan error, 1)
		go func() {
			result, err := relayA.Pass(context.Background(), func(_ context.Context, event Envelope) error {
				started <- event.ID
				<-release
				now = base.Add(40 * time.Second)
				return nil
			})
			resultA <- result
			errA <- err
		}()

		select {
		case id := <-started:
			if id != first.ID {
				t.Fatalf("worker A first published %q, want %q", id, first.ID)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("worker A did not start publishing")
		}

		var publishedB []string
		resultB, err := relayB.Pass(context.Background(), func(_ context.Context, event Envelope) error {
			publishedB = append(publishedB, event.ID)
			return nil
		})
		if err != nil {
			t.Fatalf("worker B pass: %v", err)
		}
		if resultB.Sent != 2 || len(publishedB) != 2 {
			t.Fatalf("worker B result=%+v published=%v, want rows 2 and 3", resultB, publishedB)
		}
		for _, id := range publishedB {
			if id == first.ID {
				t.Fatalf("worker B claimed worker A's active lease %q", id)
			}
		}
		close(release)
		if err := <-errA; err != nil {
			t.Fatalf("worker A pass: %v", err)
		}
		if result := <-resultA; result.Claimed != 1 || result.Sent != 0 || result.LeaseLost != 1 {
			t.Fatalf("worker A stale result = %+v, want Claimed=1 LeaseLost=1", result)
		}
		for _, event := range []Envelope{second, third} {
			state := readRow(t, pool, event.ID)
			if state.Status != "sent" || state.Attempts != 1 {
				t.Fatalf("untouched row %s state = %+v, want sent attempts=1", event.ID, state)
			}
		}
		firstState := readRow(t, pool, first.ID)
		if firstState.Status != "pending" || firstState.Attempts != 1 {
			t.Fatalf("abandoned lease state = %+v", firstState)
		}
	})
}
