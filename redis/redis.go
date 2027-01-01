// Package redis opens the project's shared Redis connection used for
// coordination between processes, such as outgoing rate limiting.
package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Config describes the Redis connection owned by the host process.
type Config struct {
	URL      string
	Name     string
	PoolSize int
}

// Open validates the configuration, opens a pooled client and verifies it
// with a ping. The caller owns the returned client and closes it on shutdown.
func Open(ctx context.Context, cfg Config) (*goredis.Client, error) {
	url := strings.TrimSpace(cfg.URL)
	if url == "" {
		return nil, errors.New("redis: URL is required")
	}
	options, err := goredis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("redis: parse URL: %w", err)
	}
	if cfg.PoolSize > 0 {
		options.PoolSize = cfg.PoolSize
	}
	client := goredis.NewClient(options)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("redis: ping: %w", err)
	}
	return client, nil
}

// Ready verifies the client can reach Redis for readiness probes.
func Ready(ctx context.Context, client *goredis.Client) error {
	if client == nil {
		return errors.New("redis: nil client")
	}
	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: ping: %w", err)
	}
	return nil
}
