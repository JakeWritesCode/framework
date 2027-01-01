package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// RateLimitMetrics holds outgoing sliding-window limiter instruments.
type RateLimitMetrics struct {
	requests *prometheus.CounterVec
	waitTime *prometheus.HistogramVec
}

// NewRateLimitMetrics registers outgoing rate limiter metrics. The domain
// label is the matched rate-limit bucket (a configured domain or request
// host), never a full URL or credential.
func NewRateLimitMetrics(registerer prometheus.Registerer) (*RateLimitMetrics, error) {
	metrics := &RateLimitMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "ratelimit",
			Name:      "requests_total",
			Help:      "Outgoing rate limit permit attempts.",
		}, []string{"domain", "outcome"}),
		waitTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "ratelimit",
			Name:      "wait_duration_seconds",
			Help:      "Time spent waiting for an outgoing rate limit permit in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"domain"}),
	}
	for _, collector := range []prometheus.Collector{metrics.requests, metrics.waitTime} {
		if err := registerer.Register(collector); err != nil {
			return nil, err
		}
	}
	return metrics, nil
}

// ObserveRequest records one permit attempt: allowed, denied or unavailable.
func (m *RateLimitMetrics) ObserveRequest(domain, outcome string) {
	if m == nil {
		return
	}
	m.requests.WithLabelValues(domain, outcome).Inc()
}

// ObserveWait records how long a caller waited for a permit.
func (m *RateLimitMetrics) ObserveWait(domain string, waited time.Duration) {
	if m == nil {
		return
	}
	m.waitTime.WithLabelValues(domain).Observe(waited.Seconds())
}
