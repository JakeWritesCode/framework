// Package ratelimit provides a Redis-backed sliding-window rate limiter for
// outgoing requests. Buckets are derived automatically from the target
// hostname: an exact hostname rule wins, otherwise the longest configured
// parent domain that covers it, otherwise the hostname itself.
package ratelimit

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Limit is a number of permits allowed per sliding window.
type Limit struct {
	Requests int
	Window   time.Duration
}

func (l Limit) validate() error {
	if l.Requests <= 0 {
		return errors.New("requests must be positive")
	}
	if l.Window <= 0 {
		return errors.New("window must be positive")
	}
	return nil
}

// ParseHostLimits parses an env-var style map of per-hostname budgets, for
// example "www.argos.co.uk=30/1m,api.example.com=5/1s". Hostnames are
// lowercased and a hostname entry also covers its subdomains unless a longer
// matching entry exists.
func ParseHostLimits(raw string) (map[string]Limit, error) {
	limits := make(map[string]Limit)
	entries := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ';' || r == '\n' || r == '\r'
	})
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		hostPart, limitPart, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("ratelimit: host limit %q: expected host=requests/window", entry)
		}
		host, err := normaliseHost(hostPart)
		if err != nil {
			return nil, fmt.Errorf("ratelimit: host limit %q: %w", entry, err)
		}
		limit, err := parseLimit(limitPart)
		if err != nil {
			return nil, fmt.Errorf("ratelimit: host limit %q: %w", entry, err)
		}
		if _, exists := limits[host]; exists {
			return nil, fmt.Errorf("ratelimit: duplicate host limit for %q", host)
		}
		limits[host] = limit
	}
	return limits, nil
}

func parseLimit(raw string) (Limit, error) {
	requestsPart, windowPart, ok := strings.Cut(strings.TrimSpace(raw), "/")
	if !ok {
		return Limit{}, errors.New("expected requests/window")
	}
	requests, err := strconv.Atoi(strings.TrimSpace(requestsPart))
	if err != nil || requests <= 0 {
		return Limit{}, fmt.Errorf("requests %q must be a positive integer", requestsPart)
	}
	window, err := time.ParseDuration(strings.TrimSpace(windowPart))
	if err != nil || window <= 0 {
		return Limit{}, fmt.Errorf("window %q must be a positive duration", windowPart)
	}
	return Limit{Requests: requests, Window: window}, nil
}

// normaliseHost extracts a lowercase hostname from a hostname, host:port or
// URL.
func normaliseHost(raw string) (string, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return "", errors.New("hostname is empty")
	}
	var host string
	if strings.Contains(value, "://") {
		parsed, err := url.Parse(value)
		if err != nil {
			return "", fmt.Errorf("parse hostname: %w", err)
		}
		host = parsed.Hostname()
	} else {
		if cut := strings.IndexAny(value, "/?#"); cut >= 0 {
			value = value[:cut]
		}
		if splitHost, _, err := net.SplitHostPort(value); err == nil {
			host = splitHost
		} else {
			host = value
		}
	}
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if host == "" {
		return "", errors.New("hostname is empty")
	}
	if strings.ContainsAny(host, " \t") {
		return "", fmt.Errorf("hostname %q contains whitespace", host)
	}
	return host, nil
}
