package ingress

import (
	"testing"
	"time"
)

func TestKeyedLimiterRefillDelayAndEviction(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	limiter := newKeyedLimiter(time.Minute, 1)
	limiter.now = func() time.Time { return now }
	limiter.idleTTL = time.Hour
	limiter.maxEntries = 2

	allowed, delay := limiter.allowWithDelay("actor-a")
	if !allowed || delay != 0 {
		t.Fatalf("first allow = (%v, %s), want true/0", allowed, delay)
	}
	allowed, delay = limiter.allowWithDelay("actor-a")
	if allowed || delay <= 0 || delay > time.Minute {
		t.Fatalf("immediate second allow = (%v, %s), want false with limiter delay", allowed, delay)
	}
	now = now.Add(30 * time.Second)
	allowed, delay = limiter.allowWithDelay("actor-a")
	if allowed || delay < 29*time.Second || delay > 30*time.Second {
		t.Fatalf("half-refill allow = (%v, %s), want ~30s delay", allowed, delay)
	}
	now = now.Add(30 * time.Second)
	allowed, delay = limiter.allowWithDelay("actor-a")
	if !allowed || delay != 0 {
		t.Fatalf("refilled allow = (%v, %s), want true/0", allowed, delay)
	}

	if allowed, _ := limiter.allowWithDelay("actor-b"); !allowed {
		t.Fatal("second actor was not allowed its own bucket")
	}
	if allowed, _ := limiter.allowWithDelay("actor-c"); !allowed {
		t.Fatal("third actor was not allowed")
	}
	limiter.mu.Lock()
	entries := len(limiter.limiters)
	limiter.mu.Unlock()
	if entries > 2 {
		t.Fatalf("bucket map entries = %d, want bounded at 2", entries)
	}

	now = now.Add(2 * time.Hour)
	if allowed, _ := limiter.allowWithDelay("actor-d"); !allowed {
		t.Fatal("actor-d was not allowed after idle expiry")
	}
	limiter.mu.Lock()
	entries = len(limiter.limiters)
	_, stillA := limiter.limiters["actor-a"]
	limiter.mu.Unlock()
	if entries != 1 || stillA {
		t.Fatalf("idle eviction entries=%d actor-a-present=%v, want only actor-d", entries, stillA)
	}
}
