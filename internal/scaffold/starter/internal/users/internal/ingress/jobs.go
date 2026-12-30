package ingress

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/riverqueue/river"

	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/jobs"
)

const exportSweepInterval = time.Hour

// ExportWorker builds one export snapshot from its opaque export ID.
type ExportWorker struct {
	river.WorkerDefaults[domain.ExportJobArgs]
	users *domain.Service
}

// Work completes the queued export idempotently.
func (w *ExportWorker) Work(ctx context.Context, job *river.Job[domain.ExportJobArgs]) error {
	return w.users.CompleteExport(ctx, job.Args.ExportID)
}

// ExportSweepWorker removes every overdue export result.
type ExportSweepWorker struct {
	river.WorkerDefaults[domain.ExportSweepArgs]
	users *domain.Service
}

// Work deletes all expired exports so missed ticks and repeats are safe.
func (w *ExportSweepWorker) Work(ctx context.Context, _ *river.Job[domain.ExportSweepArgs]) error {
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
			domain.ExportQueue: {MaxWorkers: 2},
		},
		PeriodicJobs: []*river.PeriodicJob{
			river.NewPeriodicJob(
				river.PeriodicInterval(exportSweepInterval),
				func() (river.JobArgs, *river.InsertOpts) {
					return domain.ExportSweepArgs{CorrelationID: rand.Text()},
						&river.InsertOpts{Queue: domain.ExportQueue}
				},
				&river.PeriodicJobOpts{ID: "users.export_sweep", RunOnStart: true},
			),
		},
	})
}
