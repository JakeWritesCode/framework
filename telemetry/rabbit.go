package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// RabbitMetrics holds RabbitMQ publish and consume instruments.
type RabbitMetrics struct {
	consume         *prometheus.CounterVec
	consumeDuration *prometheus.HistogramVec
	publish         *prometheus.CounterVec
	publishDuration *prometheus.HistogramVec
}

// NewRabbitMetrics registers RabbitMQ publish and consume metrics.
func NewRabbitMetrics(registerer prometheus.Registerer) (*RabbitMetrics, error) {
	metrics := &RabbitMetrics{
		consume: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "rabbit",
			Name:      "consume_total",
			Help:      "RabbitMQ message consume attempts.",
		}, []string{"queue", "outcome"}),
		consumeDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "rabbit",
			Name:      "consume_duration_seconds",
			Help:      "RabbitMQ consume attempt duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"queue", "outcome"}),
		publish: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "rabbit",
			Name:      "publish_total",
			Help:      "RabbitMQ publish attempts.",
		}, []string{"exchange", "outcome"}),
		publishDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "rabbit",
			Name:      "publish_duration_seconds",
			Help:      "RabbitMQ publish attempt duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"exchange", "outcome"}),
	}
	for _, collector := range []prometheus.Collector{
		metrics.consume,
		metrics.consumeDuration,
		metrics.publish,
		metrics.publishDuration,
	} {
		if err := registerer.Register(collector); err != nil {
			return nil, err
		}
	}
	return metrics, nil
}

// ObserveConsume records one consumer attempt.
func (m *RabbitMetrics) ObserveConsume(queue, outcome string, duration time.Duration) {
	if m == nil {
		return
	}
	m.consume.WithLabelValues(queue, outcome).Inc()
	m.consumeDuration.WithLabelValues(queue, outcome).Observe(duration.Seconds())
}

// ObservePublish records one publisher attempt.
func (m *RabbitMetrics) ObservePublish(exchange, outcome string, duration time.Duration) {
	if m == nil {
		return
	}
	m.publish.WithLabelValues(exchange, outcome).Inc()
	m.publishDuration.WithLabelValues(exchange, outcome).Observe(duration.Seconds())
}
