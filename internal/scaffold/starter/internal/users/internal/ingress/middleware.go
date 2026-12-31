package ingress

import (
	"context"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/problem"
)

const (
	defaultMaxBodyBytes      int64 = 16 << 10
	defaultRequestTimeout          = 10 * time.Second
	defaultWriteRateBurst          = 10
	defaultWriteRateInterval       = time.Second
	defaultLimiterIdleTTL          = 10 * time.Minute
	defaultLimiterMaxEntries       = 4096
)

type limiterEntry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

type keyedLimiter struct {
	mu         sync.Mutex
	limiters   map[string]*limiterEntry
	limit      rate.Limit
	interval   time.Duration
	burst      int
	idleTTL    time.Duration
	maxEntries int
	now        func() time.Time
	lastSweep  time.Time
}

func newKeyedLimiter(interval time.Duration, burst int) *keyedLimiter {
	idleTTL := defaultLimiterIdleTTL
	if interval*10 > idleTTL {
		idleTTL = interval * 10
	}
	return &keyedLimiter{
		limiters:   make(map[string]*limiterEntry),
		limit:      rate.Every(interval),
		interval:   interval,
		burst:      burst,
		idleTTL:    idleTTL,
		maxEntries: defaultLimiterMaxEntries,
		now:        time.Now,
	}
}

func (l *keyedLimiter) allowWithDelay(key string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.evictLocked(now)
	entry := l.limiters[key]
	if entry == nil {
		entry = &limiterEntry{limiter: rate.NewLimiter(l.limit, l.burst), lastSeen: now}
		l.limiters[key] = entry
	}
	entry.lastSeen = now
	reservation := entry.limiter.ReserveN(now, 1)
	if !reservation.OK() {
		return false, l.interval
	}
	delay := reservation.DelayFrom(now)
	if delay > 0 {
		reservation.CancelAt(now)
		return false, delay
	}
	return true, 0
}

func (l *keyedLimiter) evictLocked(now time.Time) {
	if l.idleTTL <= 0 || (now.Sub(l.lastSweep) < l.idleTTL && len(l.limiters) < l.maxEntries) {
		return
	}
	l.lastSweep = now
	for key, entry := range l.limiters {
		if now.Sub(entry.lastSeen) >= l.idleTTL {
			delete(l.limiters, key)
		}
	}
	for len(l.limiters) >= l.maxEntries {
		var oldestKey string
		var oldest time.Time
		for key, entry := range l.limiters {
			if oldestKey == "" || entry.lastSeen.Before(oldest) {
				oldestKey = key
				oldest = entry.lastSeen
			}
		}
		if oldestKey == "" {
			return
		}
		delete(l.limiters, oldestKey)
	}
}

func (h *HTTP) limitBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, h.maxBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

func (h *HTTP) requestDeadline(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		controller := http.NewResponseController(w)
		if r.Body != nil && r.Body != http.NoBody {
			_ = controller.SetReadDeadline(time.Now().Add(h.requestTimeout))
			defer func() { _ = controller.SetReadDeadline(time.Time{}) }()
		}
		ctx, cancel := context.WithTimeout(r.Context(), h.requestTimeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (h *HTTP) throttleWrites(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isWrite := r.Method == http.MethodPatch || r.Method == http.MethodDelete ||
			(r.Method == http.MethodPost && r.URL.Path == "/v1/users/me/exports")
		if !isWrite || (r.URL.Path != "/v1/users/me" && r.URL.Path != "/v1/users/me/exports") {
			next.ServeHTTP(w, r)
			return
		}
		key := throttleKey(r)
		if allowed, delay := h.writeLimiter.allowWithDelay(key); !allowed {
			seconds := int(math.Ceil(delay.Seconds()))
			if seconds < 1 {
				seconds = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			h.writeProblem(w, r, problem.New(http.StatusTooManyRequests, "Too many requests."))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func throttleKey(r *http.Request) string {
	identityKey := clientAddress(r)
	if actor, err := identity.FromContext(r.Context()); err == nil && strings.TrimSpace(actor.UserID) != "" {
		identityKey = actor.UserID
	}
	return identityKey + ":" + r.Method + ":" + r.URL.Path
}

func clientAddress(r *http.Request) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	if remote := strings.TrimSpace(r.RemoteAddr); remote != "" {
		return remote
	}
	return "unknown"
}

func (h *HTTP) apiMiddleware() []func(http.Handler) http.Handler {
	credentials := h.credentials
	if credentials == nil {
		credentials = func(next http.Handler) http.Handler { return next }
	}
	return []func(http.Handler) http.Handler{
		h.limitBody,
		h.requestDeadline,
		credentials,
		h.throttleWrites,
		trackResponse,
		h.validator,
	}
}
