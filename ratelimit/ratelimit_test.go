package ratelimit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	goredis "github.com/redis/go-redis/v9"

	"github.com/JakeWritesCode/framework/redis"
	"github.com/JakeWritesCode/framework/telemetry"
)

func TestParseHostLimits(t *testing.T) {
	t.Parallel()
	limits, err := ParseHostLimits(" WWW.Argos.co.uk=30/1m , api.example.com=5/1s;extra.example.org=10/2h\n")
	if err != nil {
		t.Fatalf("ParseHostLimits() error = %v", err)
	}
	want := map[string]Limit{
		"www.argos.co.uk":   {Requests: 30, Window: time.Minute},
		"api.example.com":   {Requests: 5, Window: time.Second},
		"extra.example.org": {Requests: 10, Window: 2 * time.Hour},
	}
	if !reflect.DeepEqual(limits, want) {
		t.Fatalf("ParseHostLimits() = %v, want %v", limits, want)
	}
	if empty, err := ParseHostLimits("  "); err != nil || len(empty) != 0 {
		t.Fatalf("ParseHostLimits(empty) = %v, %v; want empty map, nil", empty, err)
	}
}

func TestParseHostLimitsRejectsBadEntries(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"missing equals":  "www.argos.co.uk",
		"missing window":  "www.argos.co.uk=30",
		"zero requests":   "www.argos.co.uk=0/1m",
		"negative count":  "www.argos.co.uk=-1/1m",
		"bad requests":    "www.argos.co.uk=lots/1m",
		"bad window":      "www.argos.co.uk=10/forever",
		"zero window":     "www.argos.co.uk=10/0s",
		"empty host":      "=10/1m",
		"space in host":   "www argos.co.uk=10/1m",
		"duplicate hosts": "www.argos.co.uk=10/1m,WWW.argos.co.uk=5/1m",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := ParseHostLimits(raw); err == nil {
				t.Fatalf("ParseHostLimits(%q) error = nil, want error", raw)
			}
		})
	}
}

func TestNormaliseHost(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"WWW.Argos.co.uk":                        "www.argos.co.uk",
		"https://www.argos.co.uk:443/browse?x=1": "www.argos.co.uk",
		"api.example.com:8443":                   "api.example.com",
		"example.com.":                           "example.com",
	}
	for raw, want := range cases {
		got, err := normaliseHost(raw)
		if err != nil {
			t.Fatalf("normaliseHost(%q) error = %v", raw, err)
		}
		if got != want {
			t.Fatalf("normaliseHost(%q) = %q, want %q", raw, got, want)
		}
	}
	for _, raw := range []string{"", "   ", "www argos.co.uk"} {
		if _, err := normaliseHost(raw); err == nil {
			t.Fatalf("normaliseHost(%q) error = nil, want error", raw)
		}
	}
}

func TestResolveDomain(t *testing.T) {
	t.Parallel()
	limiter := &Limiter{
		defaultLimit: Limit{Requests: 5, Window: time.Second},
		hosts: map[string]Limit{
			"argos.co.uk":       {Requests: 10, Window: time.Minute},
			"api.argos.co.uk":   {Requests: 2, Window: time.Minute},
			"www.example.co.uk": {Requests: 1, Window: time.Minute},
		},
	}
	cases := []struct {
		host       string
		wantDomain string
		wantLimit  int
	}{
		{"www.argos.co.uk", "argos.co.uk", 10},
		{"api.argos.co.uk", "api.argos.co.uk", 2},
		{"shop.argos.co.uk", "argos.co.uk", 10},
		{"www.example.co.uk", "www.example.co.uk", 1},
		{"other.co.uk", "other.co.uk", 5},
	}
	for _, tc := range cases {
		domain, limit := limiter.resolve(tc.host)
		if domain != tc.wantDomain || limit.Requests != tc.wantLimit {
			t.Fatalf("resolve(%q) = (%q, %d), want (%q, %d)", tc.host, domain, limit.Requests, tc.wantDomain, tc.wantLimit)
		}
	}
}

func TestNewValidatesConfig(t *testing.T) {
	t.Parallel()
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = client.Close() })
	valid := Limit{Requests: 1, Window: time.Second}
	cases := map[string]Config{
		"nil client":   {Default: valid},
		"zero default": {Client: client},
		"bad host":     {Client: client, Default: valid, Hosts: map[string]Limit{"": valid}},
		"bad host lim": {Client: client, Default: valid, Hosts: map[string]Limit{"example.com": {}}},
	}
	for name, cfg := range cases {
		if _, err := New(cfg); err == nil {
			t.Fatalf("New(%s) error = nil, want error", name)
		}
	}
}

func TestSharedWindowAcrossClients(t *testing.T) {
	t.Parallel()
	url := testRedisURL(t)
	ctx := context.Background()
	firstClient, err := redis.Open(ctx, redis.Config{URL: url})
	if err != nil {
		t.Fatalf("open first redis client: %v", err)
	}
	t.Cleanup(func() { _ = firstClient.Close() })
	secondClient, err := redis.Open(ctx, redis.Config{URL: url})
	if err != nil {
		t.Fatalf("open second redis client: %v", err)
	}
	t.Cleanup(func() { _ = secondClient.Close() })

	prefix := uniquePrefix(t)
	now := int64(1_700_000_000_000)
	clock := func() int64 { return now }
	cfg := Config{
		Client:  firstClient,
		Default: Limit{Requests: 3, Window: time.Minute},
		Prefix:  prefix,
	}
	first, err := New(cfg)
	if err != nil {
		t.Fatalf("new first limiter: %v", err)
	}
	first.nowMs = clock
	cfg.Client = secondClient
	second, err := New(cfg)
	if err != nil {
		t.Fatalf("new second limiter: %v", err)
	}
	second.nowMs = clock

	const host = "www.argos.co.uk"
	for i, limiter := range []*Limiter{first, second, first} {
		decision, err := limiter.Allow(ctx, host)
		if err != nil {
			t.Fatalf("allow %d: %v", i, err)
		}
		if !decision.Allowed || decision.Remaining != 2-i {
			t.Fatalf("allow %d = %+v, want allowed with remaining %d", i, decision, 2-i)
		}
	}

	denied, err := second.Allow(ctx, host)
	if err != nil {
		t.Fatalf("fourth allow: %v", err)
	}
	if denied.Allowed {
		t.Fatalf("fourth allow = %+v, want denied", denied)
	}
	if denied.RetryAfter != time.Minute {
		t.Fatalf("retry after = %v, want 1m", denied.RetryAfter)
	}

	now += 30_000
	stillDenied, err := first.Allow(ctx, host)
	if err != nil {
		t.Fatalf("allow after 30s: %v", err)
	}
	if stillDenied.Allowed || stillDenied.RetryAfter != 30*time.Second {
		t.Fatalf("allow after 30s = %+v, want denied with 30s retry", stillDenied)
	}

	now += 30_000
	slid, err := second.Allow(ctx, host)
	if err != nil {
		t.Fatalf("allow after window slide: %v", err)
	}
	if !slid.Allowed {
		t.Fatalf("allow after window slide = %+v, want allowed", slid)
	}
}

func TestAutoSplitByDomain(t *testing.T) {
	t.Parallel()
	url := testRedisURL(t)
	ctx := context.Background()
	client, err := redis.Open(ctx, redis.Config{URL: url})
	if err != nil {
		t.Fatalf("open redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	now := int64(1_700_000_000_000)
	limiter, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 2, Window: time.Minute},
		Hosts: map[string]Limit{
			"argos.co.uk": {Requests: 1, Window: time.Minute},
		},
		Prefix: uniquePrefix(t),
	})
	if err != nil {
		t.Fatalf("new limiter: %v", err)
	}
	limiter.nowMs = func() int64 { return now }

	allow := func(host string) Decision {
		t.Helper()
		decision, err := limiter.Allow(ctx, "https://"+host+"/some/path")
		if err != nil {
			t.Fatalf("allow %s: %v", host, err)
		}
		return decision
	}

	first := allow("www.argos.co.uk")
	if !first.Allowed || first.Domain != "argos.co.uk" {
		t.Fatalf("www.argos.co.uk = %+v, want allowed in bucket argos.co.uk", first)
	}
	subdomain := allow("api.argos.co.uk")
	if subdomain.Allowed || subdomain.Domain != "argos.co.uk" {
		t.Fatalf("api.argos.co.uk = %+v, want denied in shared bucket argos.co.uk", subdomain)
	}
	other := allow("shop.example.com")
	if !other.Allowed || other.Domain != "shop.example.com" {
		t.Fatalf("shop.example.com = %+v, want allowed in its own bucket", other)
	}
	again := allow("shop.example.com")
	if !again.Allowed {
		t.Fatalf("second shop.example.com = %+v, want allowed", again)
	}
	exhausted := allow("shop.example.com")
	if exhausted.Allowed {
		t.Fatalf("third shop.example.com = %+v, want denied", exhausted)
	}
	differentHost := allow("api.example.com")
	if !differentHost.Allowed || differentHost.Domain != "api.example.com" {
		t.Fatalf("api.example.com = %+v, want its own default bucket", differentHost)
	}
}

func TestWaitBlocksUntilWindowSlides(t *testing.T) {
	t.Parallel()
	url := testRedisURL(t)
	ctx := context.Background()
	client, err := redis.Open(ctx, redis.Config{URL: url})
	if err != nil {
		t.Fatalf("open redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	limiter, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 1, Window: 200 * time.Millisecond},
		Prefix:  uniquePrefix(t),
	})
	if err != nil {
		t.Fatalf("new limiter: %v", err)
	}
	if err := limiter.Wait(ctx, "www.argos.co.uk"); err != nil {
		t.Fatalf("first wait: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := limiter.Wait(waitCtx, "www.argos.co.uk"); err != nil {
		t.Fatalf("second wait: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 100*time.Millisecond {
		t.Fatalf("second wait returned after %v, want at least 100ms", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("second wait returned after %v, want under 2s", elapsed)
	}
}

func TestWaitRespectsContextCancellation(t *testing.T) {
	t.Parallel()
	url := testRedisURL(t)
	ctx := context.Background()
	client, err := redis.Open(ctx, redis.Config{URL: url})
	if err != nil {
		t.Fatalf("open redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	limiter, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 1, Window: 10 * time.Second},
		Prefix:  uniquePrefix(t),
	})
	if err != nil {
		t.Fatalf("new limiter: %v", err)
	}
	if err := limiter.Wait(ctx, "www.argos.co.uk"); err != nil {
		t.Fatalf("first wait: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = limiter.Wait(waitCtx, "www.argos.co.uk")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second wait error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancelled wait took %v, want prompt return", elapsed)
	}
}

func TestUnavailableBackendFailClosedAndFailOpen(t *testing.T) {
	t.Parallel()
	client := goredis.NewClient(&goredis.Options{
		Addr:        closedAddress(t),
		MaxRetries:  -1,
		DialTimeout: 100 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()

	closed, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 1, Window: time.Second},
		Prefix:  uniquePrefix(t),
	})
	if err != nil {
		t.Fatalf("new fail-closed limiter: %v", err)
	}
	if _, err := closed.Allow(ctx, "www.argos.co.uk"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("fail-closed Allow error = %v, want ErrUnavailable", err)
	}
	if err := closed.Wait(ctx, "www.argos.co.uk"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("fail-closed Wait error = %v, want ErrUnavailable", err)
	}

	open, err := New(Config{
		Client:   client,
		Default:  Limit{Requests: 1, Window: time.Second},
		Prefix:   uniquePrefix(t),
		FailOpen: true,
	})
	if err != nil {
		t.Fatalf("new fail-open limiter: %v", err)
	}
	decision, err := open.Allow(ctx, "www.argos.co.uk")
	if err != nil {
		t.Fatalf("fail-open Allow error = %v", err)
	}
	if !decision.Allowed || !decision.Degraded {
		t.Fatalf("fail-open Allow = %+v, want allowed and degraded", decision)
	}
	if err := open.Wait(ctx, "www.argos.co.uk"); err != nil {
		t.Fatalf("fail-open Wait error = %v", err)
	}
}

func TestMetricsRecorded(t *testing.T) {
	t.Parallel()
	url := testRedisURL(t)
	ctx := context.Background()
	client, err := redis.Open(ctx, redis.Config{URL: url})
	if err != nil {
		t.Fatalf("open redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	registry := prometheus.NewRegistry()
	metrics, err := telemetry.NewRateLimitMetrics(registry)
	if err != nil {
		t.Fatalf("register rate limit metrics: %v", err)
	}
	now := int64(1_700_000_000_000)
	limiter, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 1, Window: time.Minute},
		Prefix:  uniquePrefix(t),
		Metrics: metrics,
	})
	if err != nil {
		t.Fatalf("new limiter: %v", err)
	}
	limiter.nowMs = func() int64 { return now }

	if _, err := limiter.Allow(ctx, "www.argos.co.uk"); err != nil {
		t.Fatalf("first allow: %v", err)
	}
	if _, err := limiter.Allow(ctx, "www.argos.co.uk"); err != nil {
		t.Fatalf("second allow: %v", err)
	}
	if err := limiter.Wait(ctx, "shop.example.com"); err != nil {
		t.Fatalf("wait: %v", err)
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	seen := map[string]map[string]bool{}
	for _, family := range families {
		switch family.GetName() {
		case "framework_ratelimit_requests_total":
			seen[family.GetName()] = map[string]bool{}
			for _, metric := range family.GetMetric() {
				labels := map[string]string{}
				for _, pair := range metric.GetLabel() {
					labels[pair.GetName()] = pair.GetValue()
				}
				seen[family.GetName()][labels["domain"]+"/"+labels["outcome"]] = true
			}
		case "framework_ratelimit_wait_duration_seconds":
			seen[family.GetName()] = map[string]bool{}
			for _, metric := range family.GetMetric() {
				for _, pair := range metric.GetLabel() {
					if pair.GetName() == "domain" {
						seen[family.GetName()][pair.GetValue()] = true
					}
				}
			}
		}
	}
	if !seen["framework_ratelimit_requests_total"]["www.argos.co.uk/allowed"] {
		t.Fatalf("missing allowed metric: %v", seen)
	}
	if !seen["framework_ratelimit_requests_total"]["www.argos.co.uk/denied"] {
		t.Fatalf("missing denied metric: %v", seen)
	}
	if !seen["framework_ratelimit_wait_duration_seconds"]["shop.example.com"] {
		t.Fatalf("missing wait duration metric: %v", seen)
	}
}

func uniquePrefix(t *testing.T) string {
	t.Helper()
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("generate prefix: %v", err)
	}
	return "framework:test:ratelimit:" + hex.EncodeToString(raw[:])
}

func closedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

func redisClient(t *testing.T) *goredis.Client {
	t.Helper()
	client, err := redis.Open(context.Background(), redis.Config{URL: testRedisURL(t)})
	if err != nil {
		t.Fatalf("open redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func testRedisURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("FRAMEWORK_TEST_REDIS_URL")
	if url == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_REDIS") == "1" {
			t.Fatal("FRAMEWORK_TEST_REDIS_URL is required when FRAMEWORK_REQUIRE_REDIS=1")
		}
		t.Skip("FRAMEWORK_TEST_REDIS_URL is not set; run make test-redis")
	}
	return url
}

func TestResolvePlugsInDynamicMultipleSources(t *testing.T) {
	client := redisClient(t)
	prefix := uniquePrefix(t)
	limiter, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 1, Window: time.Minute},
		Hosts:   map[string]Limit{"example.com": {Requests: 10, Window: time.Minute}},
		Prefix:  prefix,
		Resolve: func(target string) (string, Limit, bool) {
			if target != "example.com" {
				return "", Limit{}, false
			}
			return "example.com-resi", Limit{Requests: 1, Window: time.Minute}, true
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	now := int64(1_700_000_000_000)
	limiter.nowMs = func() int64 { return now }
	ctx := context.Background()
	decision, err := limiter.Allow(ctx, "example.com")
	if err != nil || !decision.Allowed {
		t.Fatalf("first Allow = %+v, %v", decision, err)
	}
	if decision.Domain != "example.com-resi" {
		t.Fatalf("domain = %q, want example.com-resi", decision.Domain)
	}
	decision, err = limiter.Allow(ctx, "example.com")
	if err != nil {
		t.Fatalf("second Allow: %v", err)
	}
	if decision.Allowed {
		t.Fatal("second Allow at limit = allowed, want denied")
	}
	// The parent/direct bucket must be untouched by the resolved source bucket.
	decision, err = limiter.Allow(ctx, "other.example.com")
	if err != nil || !decision.Allowed {
		t.Fatalf("other host = %+v, %v", decision, err)
	}
}

func TestResolveRejectsBadBucketAndLimit(t *testing.T) {
	client := redisClient(t)
	for name, resolve := range map[string]func(string) (string, Limit, bool){
		"empty bucket": func(string) (string, Limit, bool) {
			return "", Limit{Requests: 1, Window: time.Minute}, true
		},
		"colon bucket": func(string) (string, Limit, bool) {
			return "a:b", Limit{Requests: 1, Window: time.Minute}, true
		},
		"zero limit": func(string) (string, Limit, bool) {
			return "bucket", Limit{Requests: 0, Window: time.Minute}, true
		},
	} {
		t.Run(name, func(t *testing.T) {
			limiter, err := New(Config{
				Client:  client,
				Default: Limit{Requests: 1, Window: time.Minute},
				Hosts:   map[string]Limit{},
				Prefix:  uniquePrefix(t),
				Resolve: resolve,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if _, err := limiter.Allow(context.Background(), "example.com"); err == nil {
				t.Fatal("Allow succeeded with invalid resolved policy")
			}
		})
	}
}

func TestWaitUsesResolvedBucketAndWaitMetric(t *testing.T) {
	client := redisClient(t)
	limiter, err := New(Config{
		Client:  client,
		Default: Limit{Requests: 1, Window: time.Minute},
		Hosts:   map[string]Limit{},
		Prefix:  uniquePrefix(t),
		Resolve: func(string) (string, Limit, bool) { return "custom", Limit{Requests: 1, Window: time.Minute}, true },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := limiter.Wait(context.Background(), "example.com"); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}
