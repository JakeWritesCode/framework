package telemetry

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/JakeWritesCode/framework/problem"
)

// RequestIDHeader carries the request and correlation ID.
const RequestIDHeader = "X-Request-ID"

type requestIDKey struct{}

// RequestIDFromContext returns the request ID placed by RequestID middleware.
func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// RequestID assigns a bounded request ID, returns it in the response header
// and stores it in the request context and request headers.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := validRequestID(r.Header.Get(RequestIDHeader))
		if id == "" {
			id = rand.Text()
		}
		ctx := context.WithValue(r.Context(), requestIDKey{}, id)
		r = r.WithContext(ctx)
		r.Header.Set(RequestIDHeader, id)
		w.Header().Set(RequestIDHeader, id)
		next.ServeHTTP(w, r)
	})
}

func validRequestID(value string) string {
	if value == "" || len(value) > 128 {
		return ""
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c <= 0x20 || c >= 0x7f {
			return ""
		}
	}
	return value
}

// Recover converts a handler panic into one safe Problem response when the
// response has not started yet.
func Recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if recovered == http.ErrAbortHandler {
				panic(recovered)
			}
			setErrorClass(r.Context(), "panic")
			problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
		}()
		next.ServeHTTP(w, r)
	})
}

type requestState struct {
	mu         sync.Mutex
	errorClass string
}

type requestStateKey struct{}

func setErrorClass(ctx context.Context, class string) {
	state, _ := ctx.Value(requestStateKey{}).(*requestState)
	if state == nil {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	state.errorClass = class
}

func (s *requestState) getErrorClass() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.errorClass
}

// HTTPMetrics holds the default framework HTTP instruments.
type HTTPMetrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// NewHTTPMetrics registers HTTP request counters and latency histograms.
func NewHTTPMetrics(registerer prometheus.Registerer) (*HTTPMetrics, error) {
	metrics := &HTTPMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "http",
			Name:      "requests_total",
			Help:      "HTTP requests completed.",
		}, []string{"method", "route", "status_class"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "http",
			Name:      "request_duration_seconds",
			Help:      "HTTP request duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"method", "route"}),
	}
	if err := registerer.Register(metrics.requests); err != nil {
		return nil, err
	}
	if err := registerer.Register(metrics.duration); err != nil {
		return nil, err
	}
	return metrics, nil
}

// LogRequests records one completion log and metrics sample per request. It
// must wrap Recover so it observes the final status and panic classification.
func LogRequests(logger *slog.Logger, metrics *HTTPMetrics, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := &requestState{}
		routeCtx := chi.NewRouteContext()
		ctx := context.WithValue(r.Context(), requestStateKey{}, state)
		ctx = context.WithValue(ctx, chi.RouteCtxKey, routeCtx)
		r = r.WithContext(ctx)

		writer := &responseWriter{ResponseWriter: w}
		start := time.Now()
		next.ServeHTTP(writer, r)
		elapsed := time.Since(start)

		status := writer.status
		if status == 0 {
			status = http.StatusOK
		}
		route := routeCtx.RoutePattern()
		if route == "" {
			route = "unmatched"
		}
		method := boundedMethod(r.Method)
		statusClass := statusClass(status)
		outcome := outcomeForStatus(status)
		errorClass := state.getErrorClass()
		if errorClass == "" {
			errorClass = classForStatus(status)
		}

		if metrics != nil {
			metrics.requests.WithLabelValues(method, route, statusClass).Inc()
			metrics.duration.WithLabelValues(method, route).Observe(elapsed.Seconds())
		}
		if logger != nil {
			attrs := []any{
				"request_id", RequestIDFromContext(ctx),
				"correlation_id", RequestIDFromContext(ctx),
				"operation", method + " " + route,
				"method", method,
				"route", route,
				"status", status,
				"status_class", statusClass,
				"outcome", outcome,
				"duration_ms", float64(elapsed) / float64(time.Millisecond),
			}
			if errorClass != "" {
				attrs = append(attrs, "error_class", errorClass)
			}
			logger.InfoContext(ctx, "http request completed", attrs...)
		}
	})
}

type responseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *responseWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *responseWriter) Written() bool {
	return w.wroteHeader
}

func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *responseWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		if !w.wroteHeader {
			w.WriteHeader(http.StatusOK)
		}
		flusher.Flush()
	}
}

func boundedMethod(method string) string {
	switch method {
	case http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions,
		http.MethodConnect,
		http.MethodTrace:
		return method
	default:
		return "OTHER"
	}
}

func statusClass(status int) string {
	switch {
	case status >= 100 && status < 200:
		return "1xx"
	case status >= 200 && status < 300:
		return "2xx"
	case status >= 300 && status < 400:
		return "3xx"
	case status >= 400 && status < 500:
		return "4xx"
	case status >= 500 && status < 600:
		return "5xx"
	default:
		return "unknown"
	}
}

func outcomeForStatus(status int) string {
	switch {
	case status >= 500:
		return "server_error"
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return "denied"
	case status >= 400:
		return "client_error"
	default:
		return "ok"
	}
}

func classForStatus(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusUnauthorized:
		return "unauthenticated"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusMethodNotAllowed:
		return "method_not_allowed"
	}
	if status >= 500 {
		return "internal"
	}
	if status >= 400 {
		return "client_error"
	}
	return ""
}
