// Package config loads the starter's typed configuration from the environment.
package config

import (
	"errors"
	"strings"

	"example.com/you/framework/postgres"
)

// Config is the host configuration needed to run the server commands.
type Config struct {
	Database postgres.Config
}

// Load reads configuration through getenv.
func Load(getenv func(string) string) (Config, error) {
	databaseURL := strings.TrimSpace(getenv("DATABASE_URL"))
	if databaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}
	return Config{
		Database: postgres.Config{URL: databaseURL},
	}, nil
}
