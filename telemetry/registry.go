package telemetry

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// NewRegistry builds a fresh registry with explicit Go and process collectors.
func NewRegistry() (*prometheus.Registry, error) {
	registry := prometheus.NewRegistry()
	if err := registry.Register(collectors.NewGoCollector()); err != nil {
		return nil, err
	}
	if err := registry.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})); err != nil {
		return nil, err
	}
	return registry, nil
}

// NewPoolCollector exposes live pgx pool statistics for a configured pool.
func NewPoolCollector(pool *pgxpool.Pool, name string) prometheus.Collector {
	return &poolCollector{
		pool: pool,
		name: name,
		acquired: prometheus.NewDesc(
			"framework_postgres_acquired_connections",
			"Currently acquired connections in the PostgreSQL pool.",
			[]string{"name"}, nil,
		),
		idle: prometheus.NewDesc(
			"framework_postgres_idle_connections",
			"Currently idle connections in the PostgreSQL pool.",
			[]string{"name"}, nil,
		),
		maximum: prometheus.NewDesc(
			"framework_postgres_max_connections",
			"Maximum connections configured for the PostgreSQL pool.",
			[]string{"name"}, nil,
		),
		waitSeconds: prometheus.NewDesc(
			"framework_postgres_pool_wait_seconds_total",
			"Cumulative seconds waited for a PostgreSQL pool connection.",
			[]string{"name"}, nil,
		),
	}
}

type poolCollector struct {
	pool        *pgxpool.Pool
	name        string
	acquired    *prometheus.Desc
	idle        *prometheus.Desc
	maximum     *prometheus.Desc
	waitSeconds *prometheus.Desc
}

func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.acquired
	ch <- c.idle
	ch <- c.maximum
	ch <- c.waitSeconds
}

func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	if c.pool == nil {
		return
	}
	stat := c.pool.Stat()
	ch <- prometheus.MustNewConstMetric(c.acquired, prometheus.GaugeValue, float64(stat.AcquiredConns()), c.name)
	ch <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(stat.IdleConns()), c.name)
	ch <- prometheus.MustNewConstMetric(c.maximum, prometheus.GaugeValue, float64(stat.MaxConns()), c.name)
	ch <- prometheus.MustNewConstMetric(
		c.waitSeconds,
		prometheus.CounterValue,
		stat.EmptyAcquireWaitTime().Seconds(),
		c.name,
	)
}
