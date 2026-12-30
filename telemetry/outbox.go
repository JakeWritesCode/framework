package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// OutboxMetrics holds outbox backlog and publish instruments.
type OutboxMetrics struct {
	pending     prometheus.Gauge
	oldestAge   prometheus.Gauge
	failed      prometheus.Gauge
	publishes   *prometheus.CounterVec
	publishTime *prometheus.HistogramVec
}

// NewOutboxMetrics registers outbox queue and publish metrics.
func NewOutboxMetrics(registerer prometheus.Registerer) (*OutboxMetrics, error) {
	metrics := &OutboxMetrics{
		pending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "framework",
			Subsystem: "outbox",
			Name:      "pending",
			Help:      "Current pending outbox events.",
		}),
		oldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "framework",
			Subsystem: "outbox",
			Name:      "oldest_pending_age_seconds",
			Help:      "Age in seconds of the oldest pending outbox event.",
		}),
		failed: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "framework",
			Subsystem: "outbox",
			Name:      "failed",
			Help:      "Current terminal failed outbox events.",
		}),
		publishes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "outbox",
			Name:      "publish_total",
			Help:      "Outbox publish attempts.",
		}, []string{"event_type", "outcome"}),
		publishTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "outbox",
			Name:      "publish_duration_seconds",
			Help:      "Outbox publish attempt duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"event_type", "outcome"}),
	}
	if err := registerer.Register(metrics.pending); err != nil {
		return nil, err
	}
	if err := registerer.Register(metrics.oldestAge); err != nil {
		return nil, err
	}
	if err := registerer.Register(metrics.failed); err != nil {
		return nil, err
	}
	if err := registerer.Register(metrics.publishes); err != nil {
		return nil, err
	}
	if err := registerer.Register(metrics.publishTime); err != nil {
		return nil, err
	}
	return metrics, nil
}

// ObserveQueue records the current backlog snapshot.
func (m *OutboxMetrics) ObserveQueue(pending, failed int64, oldestAge time.Duration) {
	if m == nil {
		return
	}
	m.pending.Set(float64(pending))
	m.failed.Set(float64(failed))
	m.oldestAge.Set(oldestAge.Seconds())
}

// ObservePublish records one delivery attempt.
func (m *OutboxMetrics) ObservePublish(eventType, outcome string, duration time.Duration) {
	if m == nil {
		return
	}
	m.publishes.WithLabelValues(eventType, outcome).Inc()
	m.publishTime.WithLabelValues(eventType, outcome).Observe(duration.Seconds())
}
