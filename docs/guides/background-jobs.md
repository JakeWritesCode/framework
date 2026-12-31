# Add background work to an app

The framework uses [River](https://riverqueue.com/) on the project Postgres
database. The API host receives an insert-only client; the worker host owns the
running client, queue concurrency and scheduler. The starter's `users` export
and expired-export sweep are the worked example.

## Add an app-local jobs package

Keep River job arguments and queue options in the app's own
`internal/jobs` package so both the store and ingress can use them without
making the domain import River. Put typed job states and rules in `domain`.

```go
// internal/invoices/internal/jobs/jobs.go
package jobs // imported as appjobs

import "github.com/riverqueue/river"

const Queue = "invoices"

type RebuildArgs struct {
    RecordID      string `json:"record_id"`
    CorrelationID string `json:"correlation_id"`
}

func (RebuildArgs) Kind() string { return "invoices.rebuild" }

func (RebuildArgs) InsertOpts() river.InsertOpts {
    return river.InsertOpts{Queue: Queue, MaxAttempts: 3}
}

type SweepArgs struct {
    CorrelationID string `json:"correlation_id"`
}

func (SweepArgs) Kind() string { return "invoices.sweep" }
func (SweepArgs) InsertOpts() river.InsertOpts {
    return river.InsertOpts{Queue: Queue, MaxAttempts: 2}
}
```

Implement one worker per kind in the app's `internal/ingress` package. Set an
explicit timeout on each worker and carry only stable IDs and the caller's
correlation ID in arguments, never large payloads or secrets.

```go
func (w *RebuildWorker) Timeout(*river.Job[appjobs.RebuildArgs]) time.Duration {
    return 2 * time.Minute
}

func (w *RebuildWorker) Work(ctx context.Context, job *river.Job[appjobs.RebuildArgs]) error {
    return w.invoices.Rebuild(ctx, job.Args.RecordID)
}

func (w *SweepWorker) Timeout(*river.Job[appjobs.SweepArgs]) time.Duration {
    return time.Minute
}

func (w *SweepWorker) Work(ctx context.Context, _ *river.Job[appjobs.SweepArgs]) error {
    _, err := w.invoices.SweepExpired(ctx)
    return err
}
```

Register **both** workers, the queue and the periodic sweep through the shared
`jobs` package:

```go
func (a *App) RegisterJobs(register jobs.Registrar) {
    register(jobs.Definition{
        Workers: []jobs.WorkerRegistration{
            jobs.Worker(&ingress.RebuildWorker{invoices: a.users}),
            jobs.Worker(&ingress.SweepWorker{invoices: a.users}),
        },
        Queues: map[string]river.QueueConfig{
            appjobs.Queue: {MaxWorkers: 2},
        },
        PeriodicJobs: []*river.PeriodicJob{
            river.NewPeriodicJob(
                river.PeriodicInterval(time.Hour),
                func() (river.JobArgs, *river.InsertOpts) {
                    return appjobs.SweepArgs{CorrelationID: rand.Text()},
                        &river.InsertOpts{Queue: appjobs.Queue}
                },
                &river.PeriodicJobOpts{ID: "invoices.sweep", RunOnStart: true},
            ),
        },
    })
}
```

Schedules should be idempotent and sweep all overdue rows rather than assuming
every tick ran. Mint a new correlation ID for independently scheduled work.
Keep app jobs out of blank `startapp` apps until the app actually needs work.

## Enqueue with the write

In the store, call `InsertTx` in the same transaction as the application write
using the API host's insert-only client and propagate every error so the
application write rolls back when enqueueing fails:

```go
if _, err := client.InsertTx(ctx, tx, appjobs.RebuildArgs{
    RecordID:      id,
    CorrelationID: requestID,
}, nil); err != nil {
    return fmt.Errorf("enqueue invoice rebuild: %w", err)
}
```

The request and job commit or roll back together. Return only identifiers to
the worker. Domain rules decide whether and how work is built.

## Wire the two hosts

The generated host already does this for `users`:

- API (`server serve`): call `app.RegisterJobs(jobRegistry.Register)`, create
  `jobs.NewInsertClient(pool, jobRegistry)` and pass it to the app.
- Worker (`server worker`): call `app.RegisterJobs(jobRegistry.Register)` and
  `jobs.NewClient(pool, jobRegistry, logger, jobMetrics)`; start it under the
  worker lifetime and stop it with the bounded shutdown budget.

Details: [ADR 0004](../decisions/0004-api-worker-split.md) and the starter's
`internal/users/internal/ingress/jobs.go`.
