# Add background work to an app

The framework uses [River](https://riverqueue.com/) on the project Postgres
database. The API host receives an insert-only client; the worker host owns the
running client, queue concurrency and scheduler. The starter's `users` export
and expired-export sweep are the worked example.

## Register a job in an app

Keep typed arguments and the worker in the app's `internal/ingress` package.
Arguments carry stable IDs and the caller's correlation ID, never large
payloads or secrets.

```go
type RebuildArgs struct {
    RecordID      string `json:"record_id"`
    CorrelationID string `json:"correlation_id"`
}

func (RebuildArgs) Kind() string { return "invoices.rebuild" }

func (RebuildArgs) InsertOpts() river.InsertOpts {
    return river.InsertOpts{Queue: "invoices", MaxAttempts: 3}
}

type RebuildWorker struct {
    river.WorkerDefaults[RebuildArgs]
    invoices *domain.Service
}

func (w *RebuildWorker) Work(ctx context.Context, job *river.Job[RebuildArgs]) error {
    return w.invoices.Rebuild(ctx, job.Args.RecordID)
}
```

Add the app's method and register its workers, queue concurrency and any
periodic schedule through the shared `jobs` package:

```go
func (a *App) RegisterJobs(register jobs.Registrar) {
    register(jobs.Definition{
        Workers: []jobs.WorkerRegistration{jobs.Worker(&ingress.RebuildWorker{...})},
        Queues:  map[string]river.QueueConfig{"invoices": {MaxWorkers: 2}},
        PeriodicJobs: []*river.PeriodicJob{
            river.NewPeriodicJob(
                river.PeriodicInterval(time.Hour),
                func() (river.JobArgs, *river.InsertOpts) {
                    return domain.SweepArgs{CorrelationID: rand.Text()}, &river.InsertOpts{Queue: "invoices"}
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
using the API host's insert-only client:

```go
client.InsertTx(ctx, tx, RebuildArgs{RecordID: id, CorrelationID: requestID}, nil)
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
