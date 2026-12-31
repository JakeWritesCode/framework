package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/JakeWritesCode/framework/apptest"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/config"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users"
	"github.com/JakeWritesCode/framework/jobs"
	"github.com/JakeWritesCode/framework/telemetry"
)

const g16Queue = "g16"

type recordArgs struct {
	CorrelationID string `json:"correlation_id"`
	Secret        string `json:"secret"`
}

func (recordArgs) Kind() string { return "g16_record" }
func (recordArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 3}
}

type recordWorker struct {
	river.WorkerDefaults[recordArgs]
	count *atomic.Int32
}

func (w *recordWorker) Work(context.Context, *river.Job[recordArgs]) error {
	w.count.Add(1)
	return nil
}

type retryArgs struct {
	CorrelationID string `json:"correlation_id"`
	Secret        string `json:"secret"`
}

func (retryArgs) Kind() string { return "g16_retry" }
func (retryArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 3}
}

type retryWorker struct {
	river.WorkerDefaults[retryArgs]
	attempts *atomic.Int32
}

func (w *retryWorker) NextRetry(*river.Job[retryArgs]) time.Time { return time.Now() }

func (w *retryWorker) Work(context.Context, *river.Job[retryArgs]) error {
	if w.attempts.Add(1) == 1 {
		return errors.New("first attempt fails")
	}
	return nil
}

type failArgs struct {
	CorrelationID string `json:"correlation_id"`
}

func (failArgs) Kind() string { return "g16_fail" }
func (failArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 2}
}

type failWorker struct {
	river.WorkerDefaults[failArgs]
	attempts *atomic.Int32
}

func (w *failWorker) NextRetry(*river.Job[failArgs]) time.Time { return time.Now() }

func (w *failWorker) Work(context.Context, *river.Job[failArgs]) error {
	w.attempts.Add(1)
	return errors.New("always fails")
}

type blockArgs struct {
	ID string `json:"id"`
}

func (blockArgs) Kind() string { return "g16_block" }
func (blockArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 1}
}

type blockState struct {
	started chan string
	release chan struct{}
	active  atomic.Int32
	max     atomic.Int32
}

type blockWorker struct {
	river.WorkerDefaults[blockArgs]
	state *blockState
}

func (w *blockWorker) Work(_ context.Context, job *river.Job[blockArgs]) error {
	active := w.state.active.Add(1)
	for {
		max := w.state.max.Load()
		if active <= max || w.state.max.CompareAndSwap(max, active) {
			break
		}
	}
	defer w.state.active.Add(-1)
	w.state.started <- job.Args.ID
	<-w.state.release
	return nil
}

type slowArgs struct{}

func (slowArgs) Kind() string { return "g16_slow" }
func (slowArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 1}
}

type slowWorker struct {
	river.WorkerDefaults[slowArgs]
	started chan struct{}
	release chan struct{}
}

func (w *slowWorker) Work(ctx context.Context, _ *river.Job[slowArgs]) error {
	close(w.started)
	select {
	case <-w.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type periodicArgs struct {
	CorrelationID string `json:"correlation_id"`
}

func (periodicArgs) Kind() string { return "g16_periodic" }
func (periodicArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue}
}

type periodicWorker struct {
	river.WorkerDefaults[periodicArgs]
	count *atomic.Int32
}

func (w *periodicWorker) Work(context.Context, *river.Job[periodicArgs]) error {
	w.count.Add(1)
	return nil
}

func jobTestLogger(buf *syncBuffer) *slog.Logger {
	return telemetry.NewLogger(telemetry.LoggerConfig{
		Level:       slog.LevelDebug,
		JSON:        true,
		Service:     hostTestServiceName,
		Version:     hostTestVersion,
		Environment: hostTestEnvironment,
		Role:        "worker",
		Output:      buf,
	})
}

func TestRiverTransactionalInsertAndDeferredExecution(t *testing.T) {
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		ctx := context.Background()
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		metrics, err := jobs.NewMetrics(registry, db.Pool)
		if err != nil {
			t.Fatalf("new job metrics: %v", err)
		}
		var worked atomic.Int32
		register := func(registrar jobs.Registrar) {
			registrar(jobs.Definition{
				Workers: []jobs.WorkerRegistration{jobs.Worker(&recordWorker{count: &worked})},
				Queues:  map[string]river.QueueConfig{g16Queue: {MaxWorkers: 1}},
			})
		}

		insertRegistry := jobs.NewRegistry()
		register(insertRegistry.Register)
		insertClient, err := jobs.NewInsertClient(db.Pool, insertRegistry)
		if err != nil {
			t.Fatalf("new insert client: %v", err)
		}
		if insertClient == nil {
			t.Fatal("insert client is nil with registered jobs")
		}
		tx, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin rolled-back transaction: %v", err)
		}
		if _, err := insertClient.InsertTx(ctx, tx, recordArgs{
			CorrelationID: "g16-rolled-back",
			Secret:        "rolled-back-secret",
		}, nil); err != nil {
			t.Fatalf("insert rolled-back job: %v", err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatalf("rollback job transaction: %v", err)
		}
		if got := countRiverJobs(t, db.Pool, "1=1"); got != 0 {
			t.Fatalf("river jobs after rollback = %d, want 0", got)
		}

		tx, err = db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin committed transaction: %v", err)
		}
		if _, err := insertClient.InsertTx(ctx, tx, recordArgs{
			CorrelationID: "g16-committed",
			Secret:        "super-secret-argument",
		}, nil); err != nil {
			t.Fatalf("insert committed job: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit job transaction: %v", err)
		}
		if got := countRiverJobs(t, db.Pool, "state = 'available'"); got != 1 {
			t.Fatalf("available river jobs before worker start = %d, want 1", got)
		}
		if got := gaugeValue(t, registry, "framework_river_jobs", map[string]string{
			"queue": g16Queue, "state": "available",
		}); got != 1 {
			t.Fatalf("river backlog gauge before worker start = %v, want 1", got)
		}
		if got := gaugeValue(t, registry, "framework_river_oldest_ready_age_seconds", map[string]string{
			"queue": g16Queue,
		}); got < 0 {
			t.Fatalf("river oldest ready age = %v, want >= 0", got)
		}
		if worked.Load() != 0 {
			t.Fatal("job ran before worker start")
		}

		var logs syncBuffer
		runningRegistry := jobs.NewRegistry()
		register(runningRegistry.Register)
		client, err := jobs.NewClient(db.Pool, runningRegistry, jobTestLogger(&logs), metrics)
		if err != nil {
			t.Fatalf("new running client: %v", err)
		}
		if err := client.Start(context.WithoutCancel(ctx)); err != nil {
			t.Fatalf("start running client: %v", err)
		}
		t.Cleanup(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Stop(stopCtx)
		})
		waitFor(t, "committed job worked after worker start", func() bool {
			return worked.Load() == 1
		})
		waitFor(t, "river completion log with correlation", func() bool {
			records := parseJSONLogs(t, logs.String())
			return findLog(records, func(record map[string]any) bool {
				return record["msg"] == "river job completed" &&
					record["correlation_id"] == "g16-committed" &&
					record["outcome"] == "ok" &&
					record["job_kind"] == "g16_record"
			}) != nil
		})
		if strings.Contains(logs.String(), "super-secret-argument") {
			t.Fatal("river logs leaked job arguments")
		}
		if got := histogramCount(t, registry, "framework_river_job_wait_seconds", map[string]string{
			"kind": "g16_record", "queue": g16Queue,
		}); got != 1 {
			t.Fatalf("river wait histogram count = %d, want 1", got)
		}
		if got := histogramCount(t, registry, "framework_river_job_duration_seconds", map[string]string{
			"kind": "g16_record", "queue": g16Queue,
		}); got != 1 {
			t.Fatalf("river duration histogram count = %d, want 1", got)
		}
		if got := counterValue(t, registry, "framework_river_job_attempts_total", map[string]string{
			"kind": "g16_record", "queue": g16Queue, "outcome": "ok",
		}); got != 1 {
			t.Fatalf("river ok attempt counter = %v, want 1", got)
		}
		if got := gaugeValue(t, registry, "framework_river_jobs_scrape_ok", nil); got != 1 {
			t.Fatalf("river backlog scrape ok = %v, want 1", got)
		}
	})
}

func TestRiverRetryTerminalFailureQueueLimitScheduleAndShutdown(t *testing.T) {
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		ctx := context.Background()
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		metrics, err := jobs.NewMetrics(registry, db.Pool)
		if err != nil {
			t.Fatalf("new job metrics: %v", err)
		}
		blocks := &blockState{
			started: make(chan string, 4),
			release: make(chan struct{}),
		}
		slow := &slowWorker{
			started: make(chan struct{}),
			release: make(chan struct{}),
		}
		var retryAttempts atomic.Int32
		var failAttempts atomic.Int32
		var periodicCount atomic.Int32
		var logs syncBuffer
		register := func(registrar jobs.Registrar) {
			registrar(jobs.Definition{
				Workers: []jobs.WorkerRegistration{
					jobs.Worker(&retryWorker{attempts: &retryAttempts}),
					jobs.Worker(&failWorker{attempts: &failAttempts}),
					jobs.Worker(&blockWorker{state: blocks}),
					jobs.Worker(slow),
					jobs.Worker(&periodicWorker{count: &periodicCount}),
				},
				Queues: map[string]river.QueueConfig{g16Queue: {MaxWorkers: 1}},
				PeriodicJobs: []*river.PeriodicJob{
					river.NewPeriodicJob(
						river.PeriodicInterval(time.Hour),
						func() (river.JobArgs, *river.InsertOpts) {
							return periodicArgs{CorrelationID: "g16-periodic"}, &river.InsertOpts{Queue: g16Queue}
						},
						&river.PeriodicJobOpts{ID: "g16-periodic", RunOnStart: true},
					),
				},
			})
		}
		jobRegistry := jobs.NewRegistry()
		register(jobRegistry.Register)
		client, err := jobs.NewClient(db.Pool, jobRegistry, jobTestLogger(&logs), metrics)
		if err != nil {
			t.Fatalf("new running client: %v", err)
		}
		if err := client.Start(context.WithoutCancel(ctx)); err != nil {
			t.Fatalf("start running client: %v", err)
		}
		stopped := false
		t.Cleanup(func() {
			if stopped {
				return
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Stop(stopCtx)
		})

		periodicDeadline := time.Now().Add(10 * time.Second)
		for periodicCount.Load() < 1 {
			if time.Now().After(periodicDeadline) {
				t.Fatal("timed out waiting for due periodic schedule to run on start")
			}
			time.Sleep(20 * time.Millisecond)
		}

		retryResult, err := client.Insert(ctx, retryArgs{
			CorrelationID: "g16-retry",
			Secret:        "retry-secret-argument",
		}, nil)
		if err != nil {
			t.Fatalf("insert retry job: %v", err)
		}
		waitFor(t, "retry job completed after one retry", func() bool {
			return retryAttempts.Load() == 2 && riverJobState(t, db.Pool, retryResult.Job.ID) == "completed"
		})
		failResult, err := client.Insert(ctx, failArgs{CorrelationID: "g16-fail"}, nil)
		if err != nil {
			t.Fatalf("insert failing job: %v", err)
		}
		waitFor(t, "terminal failure discarded", func() bool {
			return failAttempts.Load() == 2 && riverJobState(t, db.Pool, failResult.Job.ID) == "discarded"
		})
		if got := counterValue(t, registry, "framework_river_job_attempts_total", map[string]string{
			"kind": "g16_retry", "queue": g16Queue, "outcome": "ok",
		}); got != 1 {
			t.Fatalf("retry ok attempt counter = %v, want 1", got)
		}
		if got := counterValue(t, registry, "framework_river_job_attempts_total", map[string]string{
			"kind": "g16_fail", "queue": g16Queue, "outcome": "terminal_failure",
		}); got != 1 {
			t.Fatalf("terminal failure counter = %v, want 1", got)
		}
		if got := counterValue(t, registry, "framework_river_job_retries_total", map[string]string{
			"kind": "g16_fail", "queue": g16Queue,
		}); got != 1 {
			t.Fatalf("fail retry counter = %v, want 1", got)
		}
		if strings.Contains(logs.String(), "retry-secret-argument") {
			t.Fatal("river logs leaked retry arguments")
		}

		// Explicit queue concurrency: one job at a time for the g16 queue.
		firstBlock, err := client.Insert(ctx, blockArgs{ID: "first"}, nil)
		if err != nil {
			t.Fatalf("insert first block job: %v", err)
		}
		secondBlock, err := client.Insert(ctx, blockArgs{ID: "second"}, nil)
		if err != nil {
			t.Fatalf("insert second block job: %v", err)
		}
		select {
		case id := <-blocks.started:
			if id != "first" {
				t.Fatalf("first blocking job started = %q", id)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("first blocking job did not start")
		}
		select {
		case id := <-blocks.started:
			t.Fatalf("second blocking job started while queue limit was 1: %q", id)
		case <-time.After(150 * time.Millisecond):
		}
		if got := blocks.max.Load(); got != 1 {
			t.Fatalf("max concurrent block jobs = %d, want 1", got)
		}
		close(blocks.release)
		waitFor(t, "both blocking jobs completed", func() bool {
			return riverJobState(t, db.Pool, firstBlock.Job.ID) == "completed" &&
				riverJobState(t, db.Pool, secondBlock.Job.ID) == "completed"
		})

		// Shutdown waits for in-flight work to drain within its budget.
		slowResult, err := client.Insert(ctx, slowArgs{}, nil)
		if err != nil {
			t.Fatalf("insert slow job: %v", err)
		}
		select {
		case <-slow.started:
		case <-time.After(3 * time.Second):
			t.Fatal("slow job did not start")
		}
		stopDone := make(chan error, 1)
		go func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stopDone <- client.Stop(stopCtx)
		}()
		select {
		case err := <-stopDone:
			t.Fatalf("client stopped before draining in-flight job: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
		close(slow.release)
		select {
		case err := <-stopDone:
			stopped = true
			if err != nil {
				t.Fatalf("client stop: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("client did not stop after job released")
		}
		if got := riverJobState(t, db.Pool, slowResult.Job.ID); got != "completed" {
			t.Fatalf("slow job state after drain = %q, want completed", got)
		}
	})
}

func TestHostAndWorkerWireRiverJobsAndKeepRiverOptional(t *testing.T) {
	dsn := newTestDatabase(t)
	applyMigrations(t, dsn)
	env := newHostTestEnv(t, dsn)
	cfg := env.cfg
	var worked atomic.Int32
	register := func(registrar jobs.Registrar) {
		registrar(jobs.Definition{
			Workers: []jobs.WorkerRegistration{jobs.Worker(&recordWorker{count: &worked})},
			Queues:  map[string]river.QueueConfig{g16Queue: {MaxWorkers: 1}},
		})
	}
	api, err := newHost(context.Background(), cfg, hostOptions{
		Logger:       hostTestLogger(&syncBuffer{}),
		RegisterJobs: register,
	})
	if err != nil {
		t.Fatalf("create API host with jobs: %v", err)
	}
	if api.jobs == nil {
		t.Fatal("API host insert-only job client is nil with registered jobs")
	}
	if _, err := api.jobs.Insert(context.Background(), recordArgs{
		CorrelationID: "g16-host",
	}, nil); err != nil {
		t.Fatalf("insert job through API insert-only client: %v", err)
	}
	if worked.Load() != 0 {
		t.Fatal("API host executed a job")
	}

	workerCfg, err := config.LoadWorker(func(key string) string {
		switch key {
		case "DATABASE_URL":
			return dsn
		case "WORKER_ADMIN_ADDR":
			return "127.0.0.1:0"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("worker config: %v", err)
	}
	workerCfg.ShutdownTimeout = 5 * time.Second
	worker, err := newWorker(context.Background(), workerCfg, workerOptions{
		Logger:        workerTestLogger(&syncBuffer{}),
		AdminListener: nil,
		RegisterJobs:  register,
	})
	if err != nil {
		t.Fatalf("create worker with jobs: %v", err)
	}
	if worker.jobClient == nil {
		t.Fatal("worker running job client is nil with registered jobs")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.run(ctx) }()
	stopped := false
	t.Cleanup(func() {
		cancel()
		if stopped {
			return
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("worker run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	})
	waitFor(t, "job inserted by API runs in worker", func() bool {
		return worked.Load() == 1
	})
	cancel()
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatalf("worker stop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}

	emptyClient, err := jobs.NewInsertClient(api.pool, jobs.NewRegistry())
	if err != nil {
		t.Fatalf("create client for empty registry: %v", err)
	}
	if emptyClient != nil {
		t.Fatal("an empty job registry should keep River optional")
	}
}

func countRiverJobs(t *testing.T, pool *pgxpool.Pool, where string) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM river_job WHERE "+where).Scan(&count); err != nil {
		t.Fatalf("count river jobs: %v", err)
	}
	return count
}

func riverJobState(t *testing.T, pool *pgxpool.Pool, id int64) string {
	t.Helper()
	var state string
	err := pool.QueryRow(
		context.Background(),
		"SELECT state::text FROM river_job WHERE id = $1",
		id,
	).Scan(&state)
	if err != nil {
		return ""
	}
	return state
}

type secretErrorArgs struct {
	CorrelationID string `json:"correlation_id"`
}

func (secretErrorArgs) Kind() string { return "g16_secret_error" }
func (secretErrorArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 1}
}

type secretErrorWorker struct {
	river.WorkerDefaults[secretErrorArgs]
}

func (secretErrorWorker) Work(context.Context, *river.Job[secretErrorArgs]) error {
	return errors.New("synthetic-private-value returned")
}

type secretPanicArgs struct {
	CorrelationID string `json:"correlation_id"`
}

func (secretPanicArgs) Kind() string { return "g16_secret_panic" }
func (secretPanicArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 1}
}

type secretPanicWorker struct {
	river.WorkerDefaults[secretPanicArgs]
}

func (secretPanicWorker) Work(context.Context, *river.Job[secretPanicArgs]) error {
	panic("synthetic-private-value panic")
}

type interruptArgs struct {
	CorrelationID string `json:"correlation_id"`
}

func (interruptArgs) Kind() string { return "g16_interrupt" }
func (interruptArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: g16Queue, MaxAttempts: 1}
}

type interruptWorker struct {
	river.WorkerDefaults[interruptArgs]
	attempts *atomic.Int32
	started  chan struct{}
}

func (w *interruptWorker) Work(ctx context.Context, _ *river.Job[interruptArgs]) error {
	if w.attempts.Add(1) == 1 {
		close(w.started)
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

type defaultArgs struct {
	CorrelationID string `json:"correlation_id"`
}

func (defaultArgs) Kind() string { return "g16_default" }

type defaultWorker struct {
	river.WorkerDefaults[defaultArgs]
	count *atomic.Int32
}

func (w *defaultWorker) Work(context.Context, *river.Job[defaultArgs]) error {
	w.count.Add(1)
	return nil
}

func TestRiverRedactsRawErrorsAndPanics(t *testing.T) {
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		ctx := context.Background()
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		metrics, err := jobs.NewMetrics(registry, db.Pool)
		if err != nil {
			t.Fatalf("new job metrics: %v", err)
		}
		var logs syncBuffer
		jobRegistry := jobs.NewRegistry()
		jobRegistry.Register(jobs.Definition{
			Workers: []jobs.WorkerRegistration{
				jobs.Worker(secretErrorWorker{}),
				jobs.Worker(secretPanicWorker{}),
			},
			Queues: map[string]river.QueueConfig{g16Queue: {MaxWorkers: 1}},
		})
		client, err := jobs.NewClient(db.Pool, jobRegistry, jobTestLogger(&logs), metrics)
		if err != nil {
			t.Fatalf("new running client: %v", err)
		}
		if err := client.Start(context.WithoutCancel(ctx)); err != nil {
			t.Fatalf("start running client: %v", err)
		}
		t.Cleanup(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Stop(stopCtx)
		})
		errResult, err := client.Insert(ctx, secretErrorArgs{CorrelationID: "secret-error-corr"}, nil)
		if err != nil {
			t.Fatalf("insert error job: %v", err)
		}
		panicResult, err := client.Insert(ctx, secretPanicArgs{CorrelationID: "secret-panic-corr"}, nil)
		if err != nil {
			t.Fatalf("insert panic job: %v", err)
		}
		waitFor(t, "error and panic jobs discarded", func() bool {
			return riverJobState(t, db.Pool, errResult.Job.ID) == "discarded" &&
				riverJobState(t, db.Pool, panicResult.Job.ID) == "discarded"
		})
		waitFor(t, "correlated terminal records", func() bool {
			records := parseJSONLogs(t, logs.String())
			return findLog(records, func(record map[string]any) bool {
				return record["msg"] == "river job completed" &&
					record["correlation_id"] == "secret-error-corr" &&
					record["outcome"] == "terminal_failure"
			}) != nil && findLog(records, func(record map[string]any) bool {
				return record["msg"] == "river job completed" &&
					record["correlation_id"] == "secret-panic-corr" &&
					record["outcome"] == "terminal_failure"
			}) != nil
		})
		if strings.Contains(logs.String(), "synthetic-private-value") {
			t.Fatalf("river logs leaked error or panic details:\n%s", logs.String())
		}
	})
}

func TestRiverInterruptionIsNotTerminalFailure(t *testing.T) {
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		ctx := context.Background()
		registry, err := telemetry.NewRegistry()
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		metrics, err := jobs.NewMetrics(registry, db.Pool)
		if err != nil {
			t.Fatalf("new job metrics: %v", err)
		}
		var attempts atomic.Int32
		interrupt := &interruptWorker{attempts: &attempts, started: make(chan struct{})}
		var logs syncBuffer
		register := func(registrar jobs.Registrar) {
			registrar(jobs.Definition{
				Workers: []jobs.WorkerRegistration{jobs.Worker(interrupt)},
				Queues:  map[string]river.QueueConfig{g16Queue: {MaxWorkers: 1}},
			})
		}
		firstRegistry := jobs.NewRegistry()
		register(firstRegistry.Register)
		first, err := jobs.NewClient(db.Pool, firstRegistry, jobTestLogger(&logs), metrics)
		if err != nil {
			t.Fatalf("new first client: %v", err)
		}
		if err := first.Start(context.WithoutCancel(ctx)); err != nil {
			t.Fatalf("start first client: %v", err)
		}
		result, err := first.Insert(ctx, interruptArgs{CorrelationID: "interrupt-corr"}, nil)
		if err != nil {
			t.Fatalf("insert interrupt job: %v", err)
		}
		select {
		case <-interrupt.started:
		case <-time.After(3 * time.Second):
			t.Fatal("interrupt job did not start")
		}
		hardCtx, cancelHard := context.WithTimeout(context.Background(), 5*time.Second)
		if err := first.StopAndCancel(hardCtx); err != nil {
			cancelHard()
			t.Fatalf("stop first client: %v", err)
		}
		cancelHard()
		waitFor(t, "interrupted job returned to available", func() bool {
			return riverJobState(t, db.Pool, result.Job.ID) == "available"
		})
		if got := counterValue(t, registry, "framework_river_job_attempts_total", map[string]string{
			"kind": "g16_interrupt", "queue": g16Queue, "outcome": "terminal_failure",
		}); got != 0 {
			t.Fatalf("interrupted job terminal failure counter = %v, want 0", got)
		}
		if got := counterValue(t, registry, "framework_river_job_attempts_total", map[string]string{
			"kind": "g16_interrupt", "queue": g16Queue, "outcome": "interrupted",
		}); got != 1 {
			t.Fatalf("interrupted job counter = %v, want 1", got)
		}
		secondRegistry := jobs.NewRegistry()
		register(secondRegistry.Register)
		second, err := jobs.NewClient(db.Pool, secondRegistry, jobTestLogger(&logs), metrics)
		if err != nil {
			t.Fatalf("new second client: %v", err)
		}
		if err := second.Start(context.WithoutCancel(ctx)); err != nil {
			t.Fatalf("start second client: %v", err)
		}
		t.Cleanup(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = second.Stop(stopCtx)
		})
		waitFor(t, "interrupted job succeeds after restart", func() bool {
			return riverJobState(t, db.Pool, result.Job.ID) == "completed"
		})
		if got := counterValue(t, registry, "framework_river_job_attempts_total", map[string]string{
			"kind": "g16_interrupt", "queue": g16Queue, "outcome": "ok",
		}); got != 1 {
			t.Fatalf("restarted job ok counter = %v, want 1", got)
		}
	})
}

type missingExportArgs struct {
	ExportID      string `json:"export_id"`
	CorrelationID string `json:"correlation_id"`
}

func (missingExportArgs) Kind() string { return "users.export" }
func (missingExportArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: "users", MaxAttempts: 3}
}

func TestDefaultQueueIncludedWhenAppsShareWorker(t *testing.T) {
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		ctx := context.Background()
		for _, defaultFirst := range []bool{true, false} {
			name := "named-first"
			if defaultFirst {
				name = "default-first"
			}
			t.Run(name, func(t *testing.T) {
				registry, err := telemetry.NewRegistry()
				if err != nil {
					t.Fatalf("new registry: %v", err)
				}
				metrics, err := jobs.NewMetrics(registry, db.Pool)
				if err != nil {
					t.Fatalf("new job metrics: %v", err)
				}
				var defaultWorked atomic.Int32
				defaultDef := jobs.Definition{
					Workers: []jobs.WorkerRegistration{jobs.Worker(&defaultWorker{count: &defaultWorked})},
				}
				usersApp, err := users.New(db.Pool, users.Config{})
				if err != nil {
					t.Fatalf("create users app: %v", err)
				}
				jobRegistry := jobs.NewRegistry()
				if defaultFirst {
					jobRegistry.Register(defaultDef)
					usersApp.RegisterJobs(jobRegistry.Register)
				} else {
					usersApp.RegisterJobs(jobRegistry.Register)
					jobRegistry.Register(defaultDef)
				}
				client, err := jobs.NewClient(db.Pool, jobRegistry, nil, metrics)
				if err != nil {
					t.Fatalf("new running client: %v", err)
				}
				if err := client.Start(context.WithoutCancel(ctx)); err != nil {
					t.Fatalf("start running client: %v", err)
				}
				stopped := false
				t.Cleanup(func() {
					if stopped {
						return
					}
					stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = client.Stop(stopCtx)
				})
				defaultJob, err := client.Insert(ctx, defaultArgs{CorrelationID: "default-corr"}, nil)
				if err != nil {
					t.Fatalf("insert default job: %v", err)
				}
				// Insert directly into the named queue with a missing export row:
				// CompleteExport treats missing rows as already satisfied.
				namedJob, err := client.Insert(ctx, missingExportArgs{
					ExportID: "00000000-0000-4000-8000-000000000000", CorrelationID: "named-corr",
				}, nil)
				if err != nil {
					t.Fatalf("insert named job: %v", err)
				}
				waitFor(t, "both jobs completed within limits", func() bool {
					return defaultWorked.Load() == 1 &&
						riverJobState(t, db.Pool, defaultJob.Job.ID) == "completed" &&
						riverJobState(t, db.Pool, namedJob.Job.ID) == "completed"
				})
				stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err = client.Stop(stopCtx)
				cancel()
				if err != nil {
					t.Fatalf("stop client: %v", err)
				}
				stopped = true
			})
		}
	})
}
