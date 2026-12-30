package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDatabaseUsesOnlyDatabaseSettings(t *testing.T) {
	databaseURL := "postgres://garden:garden@127.0.0.1:5432/garden?sslmode=disable"
	env := map[string]string{
		"DATABASE_URL":                  databaseURL,
		"DATABASE_POOL_NAME":            "garden-test",
		"AUTH_SESSION_TTL":              "not-a-duration",
		"AUTH_HTTP_TIMEOUT":             "also-bad",
		"AUTH_COOKIE_SECURE":            "not-a-bool",
		"SHUTDOWN_TIMEOUT":              "bad",
		"LOG_LEVEL":                     "not-a-level",
		"LOG_FORMAT":                    "not-a-format",
		"AUTH_SESSION_CLEANUP_INTERVAL": "-1s",
	}
	cfg, err := LoadDatabase(func(key string) string { return env[key] })
	if err != nil {
		t.Fatalf("LoadDatabase error = %v", err)
	}
	if cfg.URL != databaseURL || cfg.Name != "garden-test" {
		t.Fatalf("database config = %+v", cfg)
	}
}

func TestLoadDatabaseAcceptsJustDatabaseURL(t *testing.T) {
	databaseURL := "postgres://garden:garden@127.0.0.1:5432/garden?sslmode=disable"
	cfg, err := LoadDatabase(func(key string) string {
		if key == "DATABASE_URL" {
			return databaseURL
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadDatabase error = %v", err)
	}
	if cfg.URL != databaseURL || cfg.Name != "default" {
		t.Fatalf("database config = %+v", cfg)
	}
}

func TestLoadDatabaseRejectsMissingOrInvalidURL(t *testing.T) {
	if _, err := LoadDatabase(func(string) string { return "" }); err == nil {
		t.Fatal("missing DATABASE_URL accepted")
	}
	if _, err := LoadDatabase(func(key string) string {
		if key == "DATABASE_URL" {
			return "not a postgres url"
		}
		return ""
	}); err == nil {
		t.Fatal("invalid DATABASE_URL accepted")
	}
}

func TestLoadServerSettingsValidation(t *testing.T) {
	base := map[string]string{
		"DATABASE_URL": "postgres://garden:garden@127.0.0.1:5432/garden?sslmode=disable",
	}
	getenv := func(overrides map[string]string) func(string) string {
		return func(key string) string {
			if value, ok := overrides[key]; ok {
				return value
			}
			return base[key]
		}
	}
	cfg, err := Load(getenv(map[string]string{"AUTH_HTTP_TIMEOUT": "250ms"}))
	if err != nil {
		t.Fatalf("Load error = %v", err)
	}
	if cfg.Auth.HTTPTimeout != 250*time.Millisecond {
		t.Fatalf("HTTP timeout = %s, want 250ms", cfg.Auth.HTTPTimeout)
	}
	if _, err := Load(getenv(map[string]string{"AUTH_SESSION_TTL": "bad"})); err == nil ||
		!strings.Contains(err.Error(), "AUTH_SESSION_TTL") {
		t.Fatalf("malformed AUTH_SESSION_TTL error = %v", err)
	}
	if _, err := Load(getenv(map[string]string{"AUTH_HTTP_TIMEOUT": "0s"})); err == nil {
		t.Fatal("zero AUTH_HTTP_TIMEOUT accepted")
	}
}

func TestLoadParsesRabbitExpectedBindings(t *testing.T) {
	env := map[string]string{
		"DATABASE_URL":             "postgres://garden:garden@127.0.0.1:5432/garden?sslmode=disable",
		"RABBIT_EXPECTED_BINDINGS": "progress.users.deleted:users.deleted.v1|users.deleted.v2,other.queue:other.event",
	}
	cfg, err := Load(func(key string) string { return env[key] })
	if err != nil {
		t.Fatalf("Load error = %v", err)
	}
	if len(cfg.Rabbit.ExpectedBindings) != 2 {
		t.Fatalf("bindings = %+v, want 2", cfg.Rabbit.ExpectedBindings)
	}
	if cfg.Rabbit.ExpectedBindings[0].Queue != "progress.users.deleted" || len(cfg.Rabbit.ExpectedBindings[0].RoutingKeys) != 2 {
		t.Fatalf("first binding = %+v", cfg.Rabbit.ExpectedBindings[0])
	}
	env["RABBIT_EXPECTED_BINDINGS"] = "malformed-binding"
	if _, err := Load(func(key string) string { return env[key] }); err == nil || !strings.Contains(err.Error(), "RABBIT_EXPECTED_BINDINGS") {
		t.Fatalf("malformed bindings error = %v", err)
	}
}
