package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

const (
	outcomeOK              = "ok"
	outcomeError           = "error"
	outcomeTerminalFailure = "terminal_failure"
	outcomeInterrupted     = "interrupted"
	outcomeCancelled       = "cancelled"
	outcomeSnoozed         = "snoozed"
	outcomePanic           = "panic"
)

// Metrics holds River attempt, retry, wait, duration and backlog instruments.
type Metrics struct {
	attempts *prometheus.CounterVec
	retries  *prometheus.CounterVec
	wait     *prometheus.HistogramVec
	duration *prometheus.HistogramVec
}

// NewMetrics registers River middleware and backlog metrics. The queue
// collector queries the project pool using its configured search_path.
func NewMetrics(registerer prometheus.Registerer, pool *pgxpool.Pool) (*Metrics, error) {
	if registerer == nil {
		return nil, errors.New("jobs: metrics registerer is required")
	}
	if pool == nil {
		return nil, errors.New("jobs: nil metrics pool")
	}
	metrics := &Metrics{
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "river",
			Name:      "job_attempts_total",
			Help:      "River job attempts by kind, queue and outcome.",
		}, []string{"kind", "queue", "outcome"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "river",
			Name:      "job_retries_total",
			Help:      "River job attempts after the first try.",
		}, []string{"kind", "queue"}),
		wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "river",
			Name:      "job_wait_seconds",
			Help:      "Time from when a River job became runnable to when it started.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"kind", "queue"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "river",
			Name:      "job_duration_seconds",
			Help:      "Time spent working one River job attempt.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"kind", "queue"}),
	}
	for _, collector := range []prometheus.Collector{
		metrics.attempts,
		metrics.retries,
		metrics.wait,
		metrics.duration,
		newQueueCollector(pool),
	} {
		if err := registerer.Register(collector); err != nil {
			return nil, err
		}
	}
	return metrics, nil
}

// Middleware returns the River worker middleware that records metrics and
// completion logs. It never logs job arguments.
func (m *Metrics) Middleware(logger *slog.Logger) rivertype.Middleware {
	return &metricsMiddleware{metrics: m, logger: logger}
}

type metricsMiddleware struct {
	river.MiddlewareDefaults
	metrics *Metrics
	logger  *slog.Logger
}

func (m *metricsMiddleware) Work(
	ctx context.Context,
	job *rivertype.JobRow,
	doInner func(context.Context) error,
) (err error) {
	start := time.Now()
	if job.AttemptedAt != nil {
		m.metrics.wait.WithLabelValues(job.Kind, job.Queue).Observe(
			job.AttemptedAt.Sub(job.ScheduledAt).Seconds(),
		)
	}
	if job.Attempt > 1 {
		m.metrics.retries.WithLabelValues(job.Kind, job.Queue).Inc()
	}
	defer func() {
		duration := time.Since(start)
		if recovered := recover(); recovered != nil {
			outcome := outcomePanic
			errorClass := "panic"
			if job.Attempt >= job.MaxAttempts {
				outcome = outcomeTerminalFailure
				errorClass = "panic_failed"
			}
			m.metrics.attempts.WithLabelValues(job.Kind, job.Queue, outcome).Inc()
			m.metrics.duration.WithLabelValues(job.Kind, job.Queue).Observe(duration.Seconds())
			m.logCompletion(job, outcome, errorClass, duration)
			panic(recovered)
		}
		outcome, errorClass := jobOutcome(ctx, err, job)
		m.metrics.attempts.WithLabelValues(job.Kind, job.Queue, outcome).Inc()
		m.metrics.duration.WithLabelValues(job.Kind, job.Queue).Observe(duration.Seconds())
		m.logCompletion(job, outcome, errorClass, duration)
	}()
	return doInner(ctx)
}

func jobOutcome(ctx context.Context, err error, job *rivertype.JobRow) (string, string) {
	var cancel *river.JobCancelError
	var snooze *river.JobSnoozeError
	switch {
	case err == nil:
		return outcomeOK, ""
	case errors.As(err, &cancel):
		return outcomeCancelled, "cancelled"
	case errors.As(err, &snooze):
		return outcomeSnoozed, "snoozed"
	case errors.Is(ctx.Err(), context.Canceled):
		return outcomeInterrupted, "interrupted"
	case job.Attempt >= job.MaxAttempts:
		return outcomeTerminalFailure, "job_failed"
	default:
		return outcomeError, "job_failed"
	}
}

func (m *metricsMiddleware) logCompletion(
	job *rivertype.JobRow,
	outcome string,
	errorClass string,
	duration time.Duration,
) {
	if m.logger == nil {
		return
	}
	correlationID := jobCorrelationID(job.EncodedArgs)
	attrs := []any{
		"request_id", correlationID,
		"correlation_id", correlationID,
		"operation", "river.job",
		"job_id", job.ID,
		"job_kind", job.Kind,
		"queue", job.Queue,
		"attempt", job.Attempt,
		"outcome", outcome,
		"duration_ms", float64(duration) / float64(time.Millisecond),
	}
	if errorClass != "" {
		attrs = append(attrs, "error_class", errorClass)
	}
	m.logger.Info("river job completed", attrs...)
}

func jobCorrelationID(encodedArgs []byte) string {
	var envelope struct {
		CorrelationID string `json:"correlation_id"`
	}
	if err := json.Unmarshal(encodedArgs, &envelope); err != nil {
		return ""
	}
	return strings.TrimSpace(envelope.CorrelationID)
}

type queueCollector struct {
	pool           *pgxpool.Pool
	backlog        *prometheus.Desc
	oldestReadyAge *prometheus.Desc
	scrapeOK       *prometheus.Desc
}

func newQueueCollector(pool *pgxpool.Pool) *queueCollector {
	return &queueCollector{
		pool: pool,
		backlog: prometheus.NewDesc(
			"framework_river_jobs",
			"Unfinished River jobs by queue and state.",
			[]string{"queue", "state"}, nil,
		),
		oldestReadyAge: prometheus.NewDesc(
			"framework_river_oldest_ready_age_seconds",
			"Age in seconds of the oldest ready River job by queue.",
			[]string{"queue"}, nil,
		),
		scrapeOK: prometheus.NewDesc(
			"framework_river_jobs_scrape_ok",
			"1 if the last River backlog scrape succeeded.",
			nil, nil,
		),
	}
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.backlog
	ch <- c.oldestReadyAge
	ch <- c.scrapeOK
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := c.collectBacklog(ctx, ch)
	ok := 1.0
	if err != nil {
		ok = 0
	}
	ch <- prometheus.MustNewConstMetric(c.scrapeOK, prometheus.GaugeValue, ok)
}

func (c *queueCollector) collectBacklog(ctx context.Context, ch chan<- prometheus.Metric) error {
	rows, err := c.pool.Query(ctx, `
		SELECT queue, state::text, count(*)
		FROM river_job
		WHERE state IN ('available', 'pending', 'retryable', 'running', 'scheduled')
		GROUP BY 1, 2`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var queue, state string
		var count int64
		if err := rows.Scan(&queue, &state, &count); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(
			c.backlog, prometheus.GaugeValue, float64(count), queue, state,
		)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	ageRows, err := c.pool.Query(ctx, `
		SELECT queue, GREATEST(0, EXTRACT(EPOCH FROM (now() - MIN(scheduled_at))))
		FROM river_job
		WHERE state IN ('available', 'retryable')
		GROUP BY queue`)
	if err != nil {
		return err
	}
	defer ageRows.Close()
	for ageRows.Next() {
		var queue string
		var seconds float64
		if err := ageRows.Scan(&queue, &seconds); err != nil {
			return err
		}
		ch <- prometheus.MustNewConstMetric(
			c.oldestReadyAge, prometheus.GaugeValue, seconds, queue,
		)
	}
	return ageRows.Err()
}
