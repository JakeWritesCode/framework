// Package config loads the starter's typed configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/JakeWritesCode/framework/outbox"
	"github.com/JakeWritesCode/framework/postgres"
	"github.com/JakeWritesCode/framework/rabbit"
	"github.com/JakeWritesCode/framework/telemetry"
)

// Config is the API host configuration needed to run serve.
type Config struct {
	Database postgres.Config
	HTTP     HTTPConfig
	Admin    AdminConfig
	API      APIConfig
	MCP      MCPConfig
	Auth     AuthConfig
	Outbox   outbox.Config
	Rabbit   RabbitConfig
	Log      telemetry.LoggerConfig
}

// WorkerConfig is the configuration needed to run worker. It intentionally
// omits browser and MCP OIDC settings so an idle worker starts without them.
type WorkerConfig struct {
	Database        postgres.Config
	Admin           AdminConfig
	Rabbit          RabbitConfig
	ProgressQueue   string
	ShutdownTimeout time.Duration
	Log             telemetry.LoggerConfig
}

// RabbitConfig configures the optional RabbitMQ publisher.
type RabbitConfig struct {
	URL              string
	Exchange         string
	ExpectedQueues   []string
	ExpectedBindings []rabbit.Binding
}

// HTTPConfig configures the public HTTP listener and shutdown deadline.
type HTTPConfig struct {
	Addr            string
	ShutdownTimeout time.Duration
}

// AdminConfig configures the private health and metrics listener.
type AdminConfig struct {
	Addr string
}

// APIConfig configures direct API bearer-token verification.
type APIConfig struct {
	Audience       string
	AllowedClients []string
}

// MCPConfig configures the public MCP endpoint and its metadata.
type MCPConfig struct {
	Issuer         string
	Resource       string
	AllowedOrigins []string
	AllowedClients []string
}

// AuthConfig configures OIDC browser sign-in and sessions.
type AuthConfig struct {
	Issuer                 string
	ClientID               string
	ClientSecret           string
	RedirectURL            string
	LogoutRedirectURL      string
	Scopes                 []string
	SessionTTL             time.Duration
	CookieSecure           bool
	SessionCleanupInterval time.Duration
	HTTPTimeout            time.Duration
}

// LoadDatabase reads only database settings for migration commands.
func LoadDatabase(getenv func(string) string) (postgres.Config, error) {
	databaseURL := strings.TrimSpace(getenv("DATABASE_URL"))
	if databaseURL == "" {
		return postgres.Config{}, errors.New("config: DATABASE_URL is required")
	}
	if _, err := pgxpool.ParseConfig(databaseURL); err != nil {
		return postgres.Config{}, fmt.Errorf("config: parse DATABASE_URL: %w", err)
	}
	return postgres.Config{
		URL:  databaseURL,
		Name: valueOr(getenv, "DATABASE_POOL_NAME", "default"),
	}, nil
}

func loadRoleDatabase(getenv func(string) string, role string, defaultMaxConns int32) (postgres.Config, error) {
	database, err := LoadDatabase(getenv)
	if err != nil {
		return postgres.Config{}, err
	}
	if name := strings.TrimSpace(getenv(role + "_DATABASE_POOL_NAME")); name != "" {
		database.Name = name
	}
	raw := strings.TrimSpace(getenv(role + "_DATABASE_MAX_CONNS"))
	if raw == "" {
		raw = strings.TrimSpace(getenv("DATABASE_MAX_CONNS"))
	}
	if raw == "" {
		database.MaxConns = defaultMaxConns
		return database, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return postgres.Config{}, fmt.Errorf("config: parse %s_DATABASE_MAX_CONNS: %w", role, err)
	}
	if value <= 0 {
		return postgres.Config{}, fmt.Errorf("config: %s_DATABASE_MAX_CONNS must be positive", role)
	}
	database.MaxConns = int32(value)
	return database, nil
}

func loadLogConfig(getenv func(string) string, role string) (telemetry.LoggerConfig, error) {
	environment := valueOr(getenv, "ENVIRONMENT", "development")
	level, err := parseLogLevel(valueOr(getenv, "LOG_LEVEL", "info"))
	if err != nil {
		return telemetry.LoggerConfig{}, err
	}
	format := strings.ToLower(strings.TrimSpace(getenv("LOG_FORMAT")))
	jsonLogs := environment != "development"
	switch format {
	case "":
	case "json":
		jsonLogs = true
	case "text":
		jsonLogs = false
	default:
		return telemetry.LoggerConfig{}, fmt.Errorf("config: LOG_FORMAT must be text or json, got %q", format)
	}
	return telemetry.LoggerConfig{
		Level:       level,
		JSON:        jsonLogs,
		Service:     valueOr(getenv, "SERVICE_NAME", "app"),
		Version:     valueOr(getenv, "APP_VERSION", "dev"),
		Environment: environment,
		Role:        role,
	}, nil
}

func loadRabbitConfig(getenv func(string) string) (RabbitConfig, error) {
	bindings, err := rabbit.ParseBindings(getenv("RABBIT_EXPECTED_BINDINGS"))
	if err != nil {
		return RabbitConfig{}, fmt.Errorf("config: parse RABBIT_EXPECTED_BINDINGS: %w", err)
	}
	return RabbitConfig{
		URL:              strings.TrimSpace(getenv("RABBIT_URL")),
		Exchange:         strings.TrimSpace(getenv("RABBIT_EXCHANGE")),
		ExpectedQueues:   splitCSV(getenv("RABBIT_EXPECTED_QUEUES")),
		ExpectedBindings: bindings,
	}, nil
}

// LoadWorker reads only the settings needed by the worker process.
func LoadWorker(getenv func(string) string) (WorkerConfig, error) {
	database, err := loadRoleDatabase(getenv, "WORKER", 4)
	if err != nil {
		return WorkerConfig{}, err
	}
	logConfig, err := loadLogConfig(getenv, "worker")
	if err != nil {
		return WorkerConfig{}, err
	}
	shutdownTimeout, err := parsePositiveDuration(getenv, "SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return WorkerConfig{}, err
	}
	rabbitConfig, err := loadRabbitConfig(getenv)
	if err != nil {
		return WorkerConfig{}, err
	}
	return WorkerConfig{
		Database: database,
		Admin: AdminConfig{
			Addr: valueOr(getenv, "WORKER_ADMIN_ADDR", "127.0.0.1:9091"),
		},
		Rabbit:          rabbitConfig,
		ProgressQueue:   valueOr(getenv, "PROGRESS_QUEUE", "progress.users.deleted"),
		ShutdownTimeout: shutdownTimeout,
		Log:             logConfig,
	}, nil
}

// Load reads full API server configuration through getenv.
func Load(getenv func(string) string) (Config, error) {
	database, err := loadRoleDatabase(getenv, "API", 10)
	if err != nil {
		return Config{}, err
	}
	logConfig, err := loadLogConfig(getenv, "api")
	if err != nil {
		return Config{}, err
	}

	shutdownTimeout, err := parsePositiveDuration(getenv, "SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	sessionTTL, err := parsePositiveDuration(getenv, "AUTH_SESSION_TTL", 12*time.Hour)
	if err != nil {
		return Config{}, err
	}
	httpTimeout, err := parsePositiveDuration(getenv, "AUTH_HTTP_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	sessionCleanupInterval, err := parseDuration(getenv, "AUTH_SESSION_CLEANUP_INTERVAL", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}
	if sessionCleanupInterval < 0 {
		return Config{}, errors.New("config: AUTH_SESSION_CLEANUP_INTERVAL must not be negative")
	}
	cookieSecure := true
	if raw := strings.TrimSpace(getenv("AUTH_COOKIE_SECURE")); raw != "" {
		cookieSecure, err = strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: parse AUTH_COOKIE_SECURE: %w", err)
		}
	}
	outboxMode, err := outbox.ParseMode(valueOr(getenv, "OUTBOX_MODE", "pending"))
	if err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	outboxRetention, err := parsePositiveDuration(getenv, "OUTBOX_LOCAL_RETENTION", 7*24*time.Hour)
	if err != nil {
		return Config{}, err
	}
	relayInterval, err := parsePositiveDuration(getenv, "OUTBOX_RELAY_INTERVAL", time.Second)
	if err != nil {
		return Config{}, err
	}
	leaseDuration, err := parsePositiveDuration(getenv, "OUTBOX_LEASE_DURATION", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	publishTimeout, err := parsePositiveDuration(getenv, "OUTBOX_PUBLISH_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	maxAttempts, err := parsePositiveInt(getenv, "OUTBOX_MAX_ATTEMPTS", 5)
	if err != nil {
		return Config{}, err
	}
	baseBackoff, err := parsePositiveDuration(getenv, "OUTBOX_BASE_BACKOFF", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	maxBackoff, err := parsePositiveDuration(getenv, "OUTBOX_MAX_BACKOFF", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}
	outboxConfig, err := outbox.Normalize(outbox.Config{
		Mode:           outboxMode,
		LocalRetention: outboxRetention,
		RelayInterval:  relayInterval,
		LeaseDuration:  leaseDuration,
		PublishTimeout: publishTimeout,
		MaxAttempts:    maxAttempts,
		BaseBackoff:    baseBackoff,
		MaxBackoff:     maxBackoff,
	})
	if err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	scopes := splitCSV(getenv("AUTH_SCOPES"))
	if len(scopes) == 0 {
		scopes = []string{"openid", "profile"}
	}

	rabbitConfig, err := loadRabbitConfig(getenv)
	if err != nil {
		return Config{}, err
	}
	return Config{
		Database: database,
		HTTP: HTTPConfig{
			Addr:            valueOr(getenv, "HTTP_ADDR", ":8080"),
			ShutdownTimeout: shutdownTimeout,
		},
		Admin: AdminConfig{
			Addr: valueOr(getenv, "API_ADMIN_ADDR", valueOr(getenv, "ADMIN_ADDR", "127.0.0.1:9090")),
		},
		API: APIConfig{
			Audience:       strings.TrimSpace(getenv("API_AUDIENCE")),
			AllowedClients: splitCSV(getenv("API_ALLOWED_CLIENTS")),
		},
		MCP: MCPConfig{
			Issuer:         strings.TrimSpace(getenv("MCP_ISSUER")),
			Resource:       strings.TrimSpace(getenv("MCP_RESOURCE")),
			AllowedOrigins: splitCSV(getenv("MCP_ALLOWED_ORIGINS")),
			AllowedClients: splitCSV(getenv("MCP_ALLOWED_CLIENTS")),
		},
		Auth: AuthConfig{
			Issuer:                 strings.TrimSpace(getenv("AUTH_ISSUER")),
			ClientID:               strings.TrimSpace(getenv("AUTH_CLIENT_ID")),
			ClientSecret:           strings.TrimSpace(getenv("AUTH_CLIENT_SECRET")),
			RedirectURL:            strings.TrimSpace(getenv("AUTH_REDIRECT_URL")),
			LogoutRedirectURL:      strings.TrimSpace(getenv("AUTH_LOGOUT_REDIRECT_URL")),
			Scopes:                 scopes,
			SessionTTL:             sessionTTL,
			CookieSecure:           cookieSecure,
			SessionCleanupInterval: sessionCleanupInterval,
			HTTPTimeout:            httpTimeout,
		},
		Outbox: outboxConfig,
		Rabbit: rabbitConfig,
		Log:    logConfig,
	}, nil
}

func parsePositiveInt(getenv func(string) string, key string, fallback int) (int, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("config: parse %s: %w", key, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("config: %s must be positive", key)
	}
	return value, nil
}

func parsePositiveDuration(getenv func(string) string, key string, fallback time.Duration) (time.Duration, error) {
	duration, err := parseDuration(getenv, key, fallback)
	if err != nil {
		return 0, err
	}
	if duration <= 0 {
		return 0, fmt.Errorf("config: %s must be positive", key)
	}
	return duration, nil
}

func parseDuration(getenv func(string) string, key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: parse %s: %w", key, err)
	}
	return duration, nil
}

func valueOr(getenv func(string) string, key, fallback string) string {
	if value := strings.TrimSpace(getenv(key)); value != "" {
		return value
	}
	return fallback
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("config: unknown LOG_LEVEL %q", raw)
	}
}

func splitCSV(raw string) []string {
	var values []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			values = append(values, trimmed)
		}
	}
	return values
}
