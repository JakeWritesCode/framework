package jobs

import (
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

// Client is the River client type used by framework hosts and apps.
type Client = river.Client[pgx.Tx]

// NewInsertClient builds a River client for enqueueing only. It returns nil
// when no app registered jobs, keeping River optional for idle projects.
func NewInsertClient(pool *pgxpool.Pool, registry *Registry) (*Client, error) {
	if pool == nil {
		return nil, errors.New("jobs: nil pool")
	}
	if registry == nil || registry.Empty() {
		return nil, nil
	}
	workers, err := registry.workers()
	if err != nil {
		return nil, err
	}
	return river.NewClient(riverpgxv5.New(pool), &river.Config{
		Workers:     workers,
		MaxAttempts: 5,
	})
}

// NewClient builds a running River client with explicit queue concurrency,
// per-app schedules and job telemetry. It returns nil when no app registered
// jobs.
func NewClient(
	pool *pgxpool.Pool,
	registry *Registry,
	logger *slog.Logger,
	metrics *Metrics,
) (*Client, error) {
	if pool == nil {
		return nil, errors.New("jobs: nil pool")
	}
	if registry == nil || registry.Empty() {
		return nil, nil
	}
	workers, err := registry.workers()
	if err != nil {
		return nil, err
	}
	queues, err := registry.queues()
	if err != nil {
		return nil, err
	}
	config := &river.Config{
		Logger:       newRiverLogger(logger),
		Workers:      workers,
		Queues:       queues,
		PeriodicJobs: registry.periodicJobs(),
		MaxAttempts:  5,
		JobTimeout:   30 * time.Second,
	}
	if metrics != nil {
		config.Middleware = []rivertype.Middleware{metrics.Middleware(logger)}
	}
	return river.NewClient(riverpgxv5.New(pool), config)
}
