package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	goredis "github.com/redis/go-redis/v9"
)

// NewRedisCollector exposes live go-redis pool statistics for a named client.
func NewRedisCollector(client *goredis.Client, name string) prometheus.Collector {
	return &redisCollector{
		client: client,
		name:   name,
		connections: prometheus.NewDesc(
			"framework_redis_connections",
			"Current Redis pool connections by state.",
			[]string{"name", "state"}, nil,
		),
		timeouts: prometheus.NewDesc(
			"framework_redis_pool_timeouts_total",
			"Cumulative Redis pool timeouts.",
			[]string{"name"}, nil,
		),
	}
}

type redisCollector struct {
	client      *goredis.Client
	name        string
	connections *prometheus.Desc
	timeouts    *prometheus.Desc
}

func (c *redisCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.connections
	ch <- c.timeouts
}

func (c *redisCollector) Collect(ch chan<- prometheus.Metric) {
	if c.client == nil {
		return
	}
	stats := c.client.PoolStats()
	if stats == nil {
		return
	}
	ch <- prometheus.MustNewConstMetric(c.connections, prometheus.GaugeValue, float64(stats.TotalConns), c.name, "total")
	ch <- prometheus.MustNewConstMetric(c.connections, prometheus.GaugeValue, float64(stats.IdleConns), c.name, "idle")
	ch <- prometheus.MustNewConstMetric(c.connections, prometheus.GaugeValue, float64(stats.StaleConns), c.name, "stale")
	ch <- prometheus.MustNewConstMetric(c.timeouts, prometheus.CounterValue, float64(stats.Timeouts), c.name)
}
