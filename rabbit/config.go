// Package rabbit adapts RabbitMQ publishing and consuming to the framework.
package rabbit

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/JakeWritesCode/framework/telemetry"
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

// Binding declares a required queue and the routing keys that must route to it.
type Binding struct {
	Queue       string
	RoutingKeys []string
}

// PublisherConfig configures a RabbitMQ publisher.
type PublisherConfig struct {
	Config
	// ExpectedQueues verifies that each queue exists before publishing.
	ExpectedQueues []string
	// ExpectedBindings verifies each queue and establishes its exchange
	// bindings on every connection (including reconnects).
	ExpectedBindings []Binding
	Metrics          *telemetry.RabbitMetrics
}

// NormalizePublisherConfig validates publisher settings and bindings.
func NormalizePublisherConfig(cfg PublisherConfig) (PublisherConfig, error) {
	shared, err := NormalizeConfig(cfg.Config)
	if err != nil {
		return PublisherConfig{}, err
	}
	cfg.Config = shared
	var queueOnly []string
	bindings := append([]Binding(nil), cfg.ExpectedBindings...)
	for _, entry := range cfg.ExpectedQueues {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, ":") {
			parsed, parseErr := ParseBindings(entry)
			if parseErr != nil {
				return PublisherConfig{}, parseErr
			}
			bindings = append(bindings, parsed...)
			continue
		}
		queueOnly = append(queueOnly, entry)
	}
	cfg.ExpectedQueues = normalizeQueueNames(queueOnly)
	bindings, err = normalizeBindings(bindings)
	if err != nil {
		return PublisherConfig{}, err
	}
	cfg.ExpectedBindings = bindings
	return cfg, nil
}

func normalizeQueueNames(queues []string) []string {
	seen := make(map[string]struct{}, len(queues))
	result := make([]string, 0, len(queues))
	for _, queue := range queues {
		queue = strings.TrimSpace(queue)
		if queue == "" {
			continue
		}
		if _, exists := seen[queue]; exists {
			continue
		}
		seen[queue] = struct{}{}
		result = append(result, queue)
	}
	return result
}

func normalizeBindings(bindings []Binding) ([]Binding, error) {
	byQueue := make(map[string]int, len(bindings))
	result := make([]Binding, 0, len(bindings))
	for _, binding := range bindings {
		binding.Queue = strings.TrimSpace(binding.Queue)
		if binding.Queue == "" {
			return nil, errors.New("rabbit: expected binding queue is required")
		}
		seenKeys := make(map[string]struct{}, len(binding.RoutingKeys))
		keys := make([]string, 0, len(binding.RoutingKeys))
		for _, key := range binding.RoutingKeys {
			key = strings.TrimSpace(key)
			if key == "" {
				continue
			}
			if _, exists := seenKeys[key]; exists {
				continue
			}
			seenKeys[key] = struct{}{}
			keys = append(keys, key)
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("rabbit: expected binding for queue %q has no routing keys", binding.Queue)
		}
		if index, exists := byQueue[binding.Queue]; exists {
			result[index].RoutingKeys = append(result[index].RoutingKeys, keys...)
			continue
		}
		byQueue[binding.Queue] = len(result)
		result = append(result, Binding{Queue: binding.Queue, RoutingKeys: keys})
	}
	return result, nil
}

// ParseBindings parses comma-separated queue:key1|key2 binding definitions.
func ParseBindings(raw string) ([]Binding, error) {
	var bindings []Binding
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		queue, keysPart, ok := strings.Cut(entry, ":")
		if !ok {
			return nil, fmt.Errorf("rabbit: expected binding %q in queue:routing_key form", entry)
		}
		queue = strings.TrimSpace(queue)
		if queue == "" {
			return nil, fmt.Errorf("rabbit: binding %q has no queue", entry)
		}
		var keys []string
		for _, key := range strings.Split(keysPart, "|") {
			key = strings.TrimSpace(key)
			if key != "" {
				keys = append(keys, key)
			}
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("rabbit: binding for queue %q has no routing key", queue)
		}
		bindings = append(bindings, Binding{Queue: queue, RoutingKeys: keys})
	}
	return normalizeBindings(bindings)
}

// Subscription is one typed event listener registration owned by a worker
// process. The host owns the consumer connection, retry loop and shutdown.
type Subscription struct {
	// App identifies the owning app in logs and metrics.
	App         string
	Queue       string
	RoutingKeys []string
	Handler     Handler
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
