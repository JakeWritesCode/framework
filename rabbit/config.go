// Package rabbit adapts RabbitMQ publishing and consuming to the framework.
package rabbit

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"example.com/you/framework/telemetry"
)

const (
	defaultExchange       = "framework.events"
	defaultConnectTimeout = 5 * time.Second
	defaultPrefetch       = 1
	defaultMaxAttempts    = 5
	defaultRetryDelay     = time.Second
	defaultHandlerTimeout = 10 * time.Second
)

// Config holds shared RabbitMQ connection and topic exchange settings.
type Config struct {
	URL            string
	Exchange       string
	ConnectTimeout time.Duration
}

// NormalizeConfig validates shared RabbitMQ settings and applies defaults.
func NormalizeConfig(cfg Config) (Config, error) {
	cfg.URL = strings.TrimSpace(cfg.URL)
	if cfg.URL == "" {
		return Config{}, errors.New("rabbit: URL is required")
	}
	cfg.Exchange = strings.TrimSpace(cfg.Exchange)
	if cfg.Exchange == "" {
		cfg.Exchange = defaultExchange
	}
	if cfg.ConnectTimeout < 0 {
		return Config{}, errors.New("rabbit: connect timeout must not be negative")
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = defaultConnectTimeout
	}
	return cfg, nil
}

// PublisherConfig configures a RabbitMQ publisher.
type PublisherConfig struct {
	Config
	ExpectedQueues []string
	Metrics        *telemetry.RabbitMetrics
}

// ConsumerConfig configures one durable consumer queue and retry policy.
type ConsumerConfig struct {
	Config
	Queue          string
	RoutingKeys    []string
	Prefetch       int
	MaxAttempts    int
	RetryDelay     time.Duration
	HandlerTimeout time.Duration
	Logger         *slog.Logger
	Metrics        *telemetry.RabbitMetrics
}

// NormalizeConsumerConfig validates consumer settings and applies defaults.
func NormalizeConsumerConfig(cfg ConsumerConfig) (ConsumerConfig, error) {
	shared, err := NormalizeConfig(cfg.Config)
	if err != nil {
		return ConsumerConfig{}, err
	}
	cfg.Config = shared
	cfg.Queue = strings.TrimSpace(cfg.Queue)
	if cfg.Queue == "" {
		return ConsumerConfig{}, errors.New("rabbit: consumer queue is required")
	}
	var routingKeys []string
	for _, key := range cfg.RoutingKeys {
		key = strings.TrimSpace(key)
		if key != "" {
			routingKeys = append(routingKeys, key)
		}
	}
	if len(routingKeys) == 0 {
		return ConsumerConfig{}, errors.New("rabbit: at least one routing key is required")
	}
	cfg.RoutingKeys = routingKeys
	if cfg.Prefetch < 0 {
		return ConsumerConfig{}, errors.New("rabbit: prefetch must not be negative")
	}
	if cfg.Prefetch == 0 {
		cfg.Prefetch = defaultPrefetch
	}
	if cfg.MaxAttempts < 0 {
		return ConsumerConfig{}, errors.New("rabbit: max attempts must not be negative")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = defaultMaxAttempts
	}
	if cfg.RetryDelay < 0 {
		return ConsumerConfig{}, errors.New("rabbit: retry delay must not be negative")
	}
	if cfg.RetryDelay == 0 {
		cfg.RetryDelay = defaultRetryDelay
	}
	if cfg.HandlerTimeout < 0 {
		return ConsumerConfig{}, errors.New("rabbit: handler timeout must not be negative")
	}
	if cfg.HandlerTimeout == 0 {
		cfg.HandlerTimeout = defaultHandlerTimeout
	}
	return cfg, nil
}

// DLQName returns the durable dead-letter queue name for queue.
func DLQName(queue string) string {
	return fmt.Sprintf("%s.dlq", queue)
}

// RetryQueueName returns the durable retry queue name for queue.
func RetryQueueName(queue string) string {
	return fmt.Sprintf("%s.retry", queue)
}
