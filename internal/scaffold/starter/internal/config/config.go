// Package config loads the starter's typed configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"example.com/you/framework/postgres"
	"example.com/you/framework/telemetry"
)

// Config is the host configuration needed to run the server commands.
type Config struct {
	Database postgres.Config
	HTTP     HTTPConfig
	Admin    AdminConfig
	MCP      MCPConfig
	Log      telemetry.LoggerConfig
}

// HTTPConfig configures the public HTTP listener and shutdown deadline.
type HTTPConfig struct {
	Addr            string
	ShutdownTimeout time.Duration
}

// AdminConfig configures the private metrics listener.
type AdminConfig struct {
	Addr string
}

// MCPConfig configures the public MCP endpoint and its metadata.
type MCPConfig struct {
	Issuer         string
	Resource       string
	AllowedOrigins []string
}

// Load reads configuration through getenv.
func Load(getenv func(string) string) (Config, error) {
	databaseURL := strings.TrimSpace(getenv("DATABASE_URL"))
	if databaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}

	environment := valueOr(getenv, "ENVIRONMENT", "development")
	level, err := parseLogLevel(valueOr(getenv, "LOG_LEVEL", "info"))
	if err != nil {
		return Config{}, err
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
		return Config{}, fmt.Errorf("config: LOG_FORMAT must be text or json, got %q", format)
	}

	shutdownTimeout := 10 * time.Second
	if raw := strings.TrimSpace(getenv("SHUTDOWN_TIMEOUT")); raw != "" {
		shutdownTimeout, err = time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("config: parse SHUTDOWN_TIMEOUT: %w", err)
		}
		if shutdownTimeout <= 0 {
			return Config{}, errors.New("config: SHUTDOWN_TIMEOUT must be positive")
		}
	}

	return Config{
		Database: postgres.Config{
			URL:  databaseURL,
			Name: valueOr(getenv, "DATABASE_POOL_NAME", "default"),
		},
		HTTP: HTTPConfig{
			Addr:            valueOr(getenv, "HTTP_ADDR", ":8080"),
			ShutdownTimeout: shutdownTimeout,
		},
		Admin: AdminConfig{
			Addr: valueOr(getenv, "ADMIN_ADDR", "127.0.0.1:9090"),
		},
		MCP: MCPConfig{
			Issuer:         strings.TrimSpace(getenv("MCP_ISSUER")),
			Resource:       strings.TrimSpace(getenv("MCP_RESOURCE")),
			AllowedOrigins: splitCSV(getenv("MCP_ALLOWED_ORIGINS")),
		},
		Log: telemetry.LoggerConfig{
			Level:       level,
			JSON:        jsonLogs,
			Service:     valueOr(getenv, "SERVICE_NAME", "app"),
			Version:     valueOr(getenv, "APP_VERSION", "dev"),
			Environment: environment,
		},
	}, nil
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
