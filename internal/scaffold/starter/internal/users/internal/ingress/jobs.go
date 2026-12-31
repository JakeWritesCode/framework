package ingress

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/riverqueue/river"

	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/domain"
	userjobs "github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/jobs"
	"github.com/JakeWritesCode/framework/jobs"
)

const exportSweepInterval = time.Hour

// ExportWorker builds one export snapshot from its opaque export ID.
type ExportWorker struct {
	river.WorkerDefaults[userjobs.ExportArgs]
	users *domain.Service
}

// Work completes the queued export idempotently and records terminal failure
// when River has exhausted the final attempt.
func (w *ExportWorker) Work(ctx context.Context, job *river.Job[userjobs.ExportArgs]) error {
	err := w.users.CompleteExport(ctx, job.Args.ExportID)
	if err != nil && job.Attempt >= job.MaxAttempts {
		if failErr := w.users.FailExport(ctx, job.Args.ExportID); failErr != nil {
			return errors.Join(err, failErr)
		}
	}
	return err
}

// ExportSweepWorker removes every overdue export result.
type ExportSweepWorker struct {
	river.WorkerDefaults[userjobs.ExportSweepArgs]
	users *domain.Service
}

// Work reconciles discarded jobs and deletes all expired exports so missed
// ticks and repeats are safe.
func (w *ExportSweepWorker) Work(ctx context.Context, _ *river.Job[userjobs.ExportSweepArgs]) error {
	if _, err := w.users.ReconcileFailedExports(ctx); err != nil {
		return err
	}
	_, err := w.users.DeleteExpiredExports(ctx, time.Now().UTC())
	return err
}

// RegisterJobs registers the users export worker, sweep worker, queue and
// periodic schedule with the host worker process.
func (h *HTTP) RegisterJobs(register jobs.Registrar) {
	if register == nil {
		return
	}
	register(jobs.Definition{
		Workers: []jobs.WorkerRegistration{
			jobs.Worker(&ExportWorker{users: h.users}),
			jobs.Worker(&ExportSweepWorker{users: h.users}),
		},
		Queues: map[string]river.QueueConfig{
			userjobs.Queue: {MaxWorkers: 2},
		},
		PeriodicJobs: []*river.PeriodicJob{
			river.NewPeriodicJob(
				river.PeriodicInterval(exportSweepInterval),
				func() (river.JobArgs, *river.InsertOpts) {
					return userjobs.ExportSweepArgs{CorrelationID: rand.Text()},
						&river.InsertOpts{Queue: userjobs.Queue}
				},
				&river.PeriodicJobOpts{ID: "users.export_sweep", RunOnStart: true},
			),
		},
	})
}
