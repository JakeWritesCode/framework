// Package telemetry builds per-host logging, metrics and HTTP middleware.
package telemetry

import (
	"io"
	"log/slog"
	"os"
)

// LoggerConfig configures a host's structured logger.
type LoggerConfig struct {
	Level       slog.Level
	JSON        bool
	Service     string
	Version     string
	Environment string
	Role        string
	Output      io.Writer
}

// NewLogger builds a logger with the host identity attached once.
func NewLogger(cfg LoggerConfig) *slog.Logger {
	output := cfg.Output
	if output == nil {
		output = os.Stdout
	}
	opts := &slog.HandlerOptions{Level: cfg.Level}
	var handler slog.Handler
	if cfg.JSON {
		handler = slog.NewJSONHandler(output, opts)
	} else {
		handler = slog.NewTextHandler(output, opts)
	}
	attrs := []any{
		"service", cfg.Service,
		"version", cfg.Version,
		"environment", cfg.Environment,
	}
	if cfg.Role != "" {
		attrs = append(attrs, "role", cfg.Role)
	}
	return slog.New(handler).With(attrs...)
}
