package ingress

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"example.com/you/framework/problem"
)

const (
	defaultMaxBodyBytes      int64 = 16 << 10
	defaultRequestTimeout          = 10 * time.Second
	defaultWriteRateBurst          = 10
	defaultWriteRateInterval       = time.Second
)

type keyedLimiter struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
	limit    rate.Limit
	burst    int
}

func newKeyedLimiter(interval time.Duration, burst int) *keyedLimiter {
	return &keyedLimiter{
		limiters: make(map[string]*rate.Limiter),
		limit:    rate.Every(interval),
		burst:    burst,
	}
}

func (l *keyedLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	limiter := l.limiters[key]
	if limiter == nil {
		limiter = rate.NewLimiter(l.limit, l.burst)
		l.limiters[key] = limiter
	}
	return limiter.Allow()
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
		ctx, cancel := context.WithTimeout(r.Context(), h.requestTimeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (h *HTTP) throttleWrites(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method != http.MethodPatch && r.Method != http.MethodDelete) || r.URL.Path != "/v1/users/me" {
			next.ServeHTTP(w, r)
			return
		}
		key := clientAddress(r) + ":" + r.Method + ":/v1/users/me"
		if !h.writeLimiter.allow(key) {
			w.Header().Set("Retry-After", "1")
			h.writeProblem(w, r, problem.New(http.StatusTooManyRequests, "Too many requests."))
			return
		}
		next.ServeHTTP(w, r)
	})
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
		h.throttleWrites,
		credentials,
		trackResponse,
		h.validator,
	}
}
