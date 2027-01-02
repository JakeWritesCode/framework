package ratelimit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/JakeWritesCode/framework/telemetry"
)

const defaultPrefix = "framework:ratelimit"

// ErrUnavailable reports that the Redis backend could not answer a permit
// request. Callers see it when the limiter is fail-closed (the default).
var ErrUnavailable = errors.New("ratelimit: backend unavailable")

// Config configures a sliding-window limiter over a shared Redis client.
type Config struct {
	Client  *goredis.Client
	Default Limit
	// Hosts maps a hostname or parent domain to its budget. A parent domain
	// entry covers its subdomains unless a longer match exists.
	Hosts map[string]Limit
	// Resolve optionally maps a normalised target host to a bucket and limit,
	// overriding Hosts/Default for that request. It lets callers plug in a
	// dynamic or multi-dimensional policy (for example per retailer and
	// outbound source) without rebuilding the limiter. It must be safe for
	// concurrent use; when ok is false the static Hosts/Default rules apply.
	Resolve func(target string) (bucket string, limit Limit, ok bool)
	Prefix  string
	// FailOpen allows requests when Redis is unavailable instead of returning
	// an error. The default is fail-closed.
	FailOpen bool
	Logger   *slog.Logger
	Metrics  *telemetry.RateLimitMetrics
}

// Limiter enforces per-domain sliding-window budgets shared across processes
// through Redis.
type Limiter struct {
	client       *goredis.Client
	defaultLimit Limit
	hosts        map[string]Limit
	resolveFn    func(target string) (bucket string, limit Limit, ok bool)
	prefix       string
	failOpen     bool
	logger       *slog.Logger
	metrics      *telemetry.RateLimitMetrics
	memberPrefix string
	sequence     atomic.Uint64
	nowMs        func() int64
}

// Decision is the outcome of one non-blocking permit attempt.
type Decision struct {
	Allowed    bool
	Degraded   bool
	Domain     string
	Limit      int
	Remaining  int
	RetryAfter time.Duration
}

// New validates the configuration and builds a limiter.
func New(cfg Config) (*Limiter, error) {
	if cfg.Client == nil {
		return nil, errors.New("ratelimit: redis client is required")
	}
	if err := cfg.Default.validate(); err != nil {
		return nil, fmt.Errorf("ratelimit: default limit: %w", err)
	}
	hosts := make(map[string]Limit, len(cfg.Hosts))
	for host, limit := range cfg.Hosts {
		normalised, err := normaliseHost(host)
		if err != nil {
			return nil, fmt.Errorf("ratelimit: host %q: %w", host, err)
		}
		if err := limit.validate(); err != nil {
			return nil, fmt.Errorf("ratelimit: host %q: %w", host, err)
		}
		hosts[normalised] = limit
	}
	prefix := strings.TrimSpace(cfg.Prefix)
	if prefix == "" {
		prefix = defaultPrefix
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, fmt.Errorf("ratelimit: generate member prefix: %w", err)
	}
	return &Limiter{
		client:       cfg.Client,
		defaultLimit: cfg.Default,
		hosts:        hosts,
		resolveFn:    cfg.Resolve,
		prefix:       prefix,
		failOpen:     cfg.FailOpen,
		logger:       logger,
		metrics:      cfg.Metrics,
		memberPrefix: hex.EncodeToString(random[:]),
	}, nil
}

// Allow attempts to take a permit without waiting.
func (l *Limiter) Allow(ctx context.Context, target string) (Decision, error) {
	host, err := normaliseHost(target)
	if err != nil {
		return Decision{}, err
	}
	bucket, limit, err := l.resolveTarget(host)
	if err != nil {
		return Decision{}, err
	}
	return l.allow(ctx, bucket, limit)
}

// Wait blocks under ctx until a permit is available and consumed.
func (l *Limiter) Wait(ctx context.Context, target string) error {
	host, err := normaliseHost(target)
	if err != nil {
		return err
	}
	bucket, limit, err := l.resolveTarget(host)
	if err != nil {
		return err
	}
	start := time.Now()
	for {
		decision, err := l.allow(ctx, bucket, limit)
		if err != nil {
			l.metrics.ObserveWait(bucket, time.Since(start))
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
		if decision.Allowed {
			l.metrics.ObserveWait(bucket, time.Since(start))
			return nil
		}
		delay := decision.RetryAfter
		if delay <= 0 {
			delay = time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			l.metrics.ObserveWait(bucket, time.Since(start))
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (l *Limiter) allow(ctx context.Context, bucket string, limit Limit) (Decision, error) {
	nowOverride := int64(0)
	if l.nowMs != nil {
		nowOverride = l.nowMs()
	}
	values, err := slidingWindowScript.Run(
		ctx,
		l.client,
		[]string{l.bucketKey(bucket)},
		limit.Window.Milliseconds(),
		limit.Requests,
		l.nextMember(),
		nowOverride,
	).Int64Slice()
	if err != nil {
		l.metrics.ObserveRequest(bucket, "unavailable")
		if l.failOpen {
			l.logger.Warn("rate limiter backend unavailable; allowing request",
				"domain", bucket,
				"error_class", "backend_unavailable",
			)
			return Decision{Allowed: true, Degraded: true, Domain: bucket, Limit: limit.Requests}, nil
		}
		return Decision{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if len(values) != 3 {
		return Decision{}, fmt.Errorf("ratelimit: unexpected script result length %d", len(values))
	}
	decision := Decision{Domain: bucket, Limit: limit.Requests}
	if values[0] == 1 {
		decision.Allowed = true
		decision.Remaining = int(values[2])
		l.metrics.ObserveRequest(bucket, "allowed")
		return decision, nil
	}
	decision.RetryAfter = time.Duration(values[1]) * time.Millisecond
	l.metrics.ObserveRequest(bucket, "denied")
	return decision, nil
}

// resolve picks the budget for a normalised hostname. Exact hosts beat parent
// domains, and the longest matching parent wins; unlisted hosts get the
// default budget in their own bucket.
func (l *Limiter) resolveTarget(host string) (string, Limit, error) {
	if l.resolveFn != nil {
		bucket, limit, ok := l.resolveFn(host)
		if ok {
			normalised, err := normaliseBucket(bucket)
			if err != nil {
				return "", Limit{}, fmt.Errorf("ratelimit: resolve %q: %w", host, err)
			}
			if err := limit.validate(); err != nil {
				return "", Limit{}, fmt.Errorf("ratelimit: resolve %q: %w", host, err)
			}
			return normalised, limit, nil
		}
	}
	bucket, limit := l.resolve(host)
	return bucket, limit, nil
}

func (l *Limiter) resolve(host string) (string, Limit) {
	if limit, ok := l.hosts[host]; ok {
		return host, limit
	}
	bestDomain := ""
	var bestLimit Limit
	for domain, limit := range l.hosts {
		if !strings.HasSuffix(host, "."+domain) {
			continue
		}
		if len(domain) > len(bestDomain) {
			bestDomain = domain
			bestLimit = limit
		}
	}
	if bestDomain != "" {
		return bestDomain, bestLimit
	}
	return host, l.defaultLimit
}

func normaliseBucket(raw string) (string, error) {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return "", errors.New("bucket is empty")
	}
	if strings.ContainsAny(value, " \t\r\n:") {
		return "", fmt.Errorf("bucket %q contains invalid characters", raw)
	}
	return value, nil
}

func (l *Limiter) bucketKey(bucket string) string {
	return l.prefix + ":" + bucket
}

func (l *Limiter) nextMember() string {
	sequence := l.sequence.Add(1)
	return l.memberPrefix + "-" + strconv.FormatUint(sequence, 10)
}

// slidingWindowScript implements a sorted-set sliding window log. Redis TIME
// gives all workers one clock; ARGV[4] overrides it for deterministic tests.
var slidingWindowScript = goredis.NewScript(`
local key = KEYS[1]
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local member = ARGV[3]
local injected = tonumber(ARGV[4])
local now
if injected > 0 then
  now = injected
else
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local count = redis.call('ZCARD', key)
if count < limit then
  redis.call('ZADD', key, now, member)
  redis.call('PEXPIRE', key, window + 1000)
  return {1, 0, limit - count - 1}
end
local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
local retry = 1
if oldest[2] then
  retry = tonumber(oldest[2]) + window - now
  if retry < 1 then retry = 1 end
end
return {0, retry, 0}
`)
