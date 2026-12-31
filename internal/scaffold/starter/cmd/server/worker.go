package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/config"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/progress"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users"
	"github.com/JakeWritesCode/framework/jobs"
	"github.com/JakeWritesCode/framework/postgres"
	"github.com/JakeWritesCode/framework/rabbit"
	"github.com/JakeWritesCode/framework/telemetry"
)

type workerOptions struct {
	Logger        *slog.Logger
	Registry      *prometheus.Registry
	AdminListener net.Listener
	RegisterJobs  func(jobs.Registrar)
}

type workerHost struct {
	cfg           config.WorkerConfig
	logger        *slog.Logger
	registry      *prometheus.Registry
	pool          *pgxpool.Pool
	adminServer   *http.Server
	adminListener net.Listener
	adminAddr     string
	rabbit        rabbit.Config
	rabbitMetrics *telemetry.RabbitMetrics
	subscriptions []rabbit.Subscription
	jobClient     *jobs.Client
	draining      atomic.Bool
}

func newWorker(ctx context.Context, cfg config.WorkerConfig, opts workerOptions) (*workerHost, error) {
	logger := opts.Logger
	if logger == nil {
		logger = telemetry.NewLogger(cfg.Log)
	}
	registry := opts.Registry
	if registry == nil {
		var err error
		registry, err = telemetry.NewRegistry()
		if err != nil {
			return nil, fmt.Errorf("create worker metrics registry: %w", err)
		}
	}

	var cleanups []func()
	cleanup := true
	defer func() {
		if cleanup {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
		}
	}()

	pool, err := postgres.Open(ctx, cfg.Database)
	if err != nil {
		return nil, err
	}
	cleanups = append(cleanups, pool.Close)

	adminListener := opts.AdminListener
	if adminListener == nil {
		adminListener, err = net.Listen("tcp", cfg.Admin.Addr)
		if err != nil {
			return nil, fmt.Errorf("listen worker admin HTTP %s: %w", cfg.Admin.Addr, err)
		}
	}
	cleanups = append(cleanups, func() { _ = adminListener.Close() })

	var rabbitCfg rabbit.Config
	if cfg.Rabbit.URL != "" {
		rabbitCfg, err = rabbit.NormalizeConfig(rabbit.Config{
			URL:      cfg.Rabbit.URL,
			Exchange: cfg.Rabbit.Exchange,
		})
		if err != nil {
			return nil, fmt.Errorf("worker RabbitMQ config: %w", err)
		}
	}
	rabbitMetrics, err := telemetry.NewRabbitMetrics(registry)
	if err != nil {
		return nil, fmt.Errorf("register worker RabbitMQ metrics: %w", err)
	}
	poolName := cfg.Database.Name
	if poolName == "" {
		poolName = "default"
	}
	if err := registry.Register(telemetry.NewPoolCollector(pool, poolName)); err != nil {
		return nil, fmt.Errorf("register worker pool metrics: %w", err)
	}

	jobRegistry := jobs.NewRegistry()
	if opts.RegisterJobs != nil {
		opts.RegisterJobs(jobRegistry.Register)
	}
	usersApp, err := users.New(pool, users.Config{})
	if err != nil {
		return nil, fmt.Errorf("create worker users app: %w", err)
	}
	usersApp.RegisterJobs(jobRegistry.Register)
	var jobClient *jobs.Client
	if !jobRegistry.Empty() {
		jobMetrics, err := jobs.NewMetrics(registry, pool)
		if err != nil {
			return nil, fmt.Errorf("register worker job metrics: %w", err)
		}
		jobClient, err = jobs.NewClient(pool, jobRegistry, logger.With("app", "jobs"), jobMetrics)
		if err != nil {
			return nil, fmt.Errorf("create worker job client: %w", err)
		}
	}

	progressApp, err := progress.New(pool, progress.Config{Queue: cfg.ProgressQueue})
	if err != nil {
		return nil, err
	}
	var subscriptions []rabbit.Subscription
	progressApp.RegisterListeners(func(subscription rabbit.Subscription) {
		subscriptions = append(subscriptions, subscription)
	})
	subscriptions, err = validateSubscriptions(subscriptions)
	if err != nil {
		return nil, err
	}

	host := &workerHost{
		cfg:           cfg,
		logger:        logger,
		registry:      registry,
		pool:          pool,
		adminListener: adminListener,
		adminAddr:     adminListener.Addr().String(),
		rabbit:        rabbitCfg,
		rabbitMetrics: rabbitMetrics,
		subscriptions: subscriptions,
		jobClient:     jobClient,
	}
	host.adminServer = &http.Server{
		Handler:           host.adminHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	cleanup = false
	return host, nil
}

func validateSubscriptions(subscriptions []rabbit.Subscription) ([]rabbit.Subscription, error) {
	seen := make(map[string]struct{}, len(subscriptions))
	validated := make([]rabbit.Subscription, 0, len(subscriptions))
	for _, subscription := range subscriptions {
		if subscription.Queue == "" {
			return nil, errors.New("worker: listener queue is required")
		}
		if len(subscription.RoutingKeys) == 0 {
			return nil, fmt.Errorf("worker: listener queue %q has no routing keys", subscription.Queue)
		}
		if subscription.Handler == nil {
			return nil, fmt.Errorf("worker: listener queue %q has no handler", subscription.Queue)
		}
		if _, duplicate := seen[subscription.Queue]; duplicate {
			return nil, fmt.Errorf("worker: duplicate listener queue %q", subscription.Queue)
		}
		seen[subscription.Queue] = struct{}{}
		if subscription.App == "" {
			subscription.App = "worker"
		}
		validated = append(validated, subscription)
	}
	return validated, nil
}

func (w *workerHost) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(w.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "text/plain; charset=utf-8")
		response.WriteHeader(http.StatusOK)
		_, _ = response.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", w.ready)
	return mux
}

func (w *workerHost) ready(response http.ResponseWriter, r *http.Request) {
	response.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if w.draining.Load() {
		response.WriteHeader(http.StatusServiceUnavailable)
		_, _ = response.Write([]byte("not ready\n"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := w.pool.Ping(ctx); err != nil {
		response.WriteHeader(http.StatusServiceUnavailable)
		_, _ = response.Write([]byte("not ready\n"))
		return
	}
	if err := migrations.Ready(ctx, w.pool); err != nil {
		response.WriteHeader(http.StatusServiceUnavailable)
		_, _ = response.Write([]byte("not ready\n"))
		return
	}
	response.WriteHeader(http.StatusOK)
	_, _ = response.Write([]byte("ready\n"))
}

func (w *workerHost) run(ctx context.Context) error {
	w.logger.Info("worker starting",
		"admin_addr", w.adminAddr,
		"subscriptions", len(w.subscriptions),
		"rabbit_enabled", w.rabbit.URL != "",
	)

	listenerCtx, stopListeners := context.WithCancel(context.Background())
	defer stopListeners()
	defer func() { _ = w.adminListener.Close() }()
	defer w.pool.Close()

	var listeners sync.WaitGroup
	if w.rabbit.URL != "" {
		for _, subscription := range w.subscriptions {
			listeners.Add(1)
			go func(subscription rabbit.Subscription) {
				defer listeners.Done()
				w.runSubscription(listenerCtx, subscription)
			}(subscription)
		}
	}

	adminResult := make(chan error, 1)
	go func() {
		adminResult <- normalizeServeError(w.adminServer.Serve(w.adminListener))
	}()

	if w.jobClient != nil {
		startResult := make(chan error, 1)
		go func() {
			startResult <- w.jobClient.Start(context.WithoutCancel(ctx))
		}()
		select {
		case err := <-startResult:
			if err != nil {
				stopListeners()
				listeners.Wait()
				_ = w.adminServer.Close()
				w.drainAdminResult(adminResult)
				return fmt.Errorf("start worker job client: %w", err)
			}
			w.logger.Info("worker jobs started")
		case <-ctx.Done():
			hardCtx, cancelHard := context.WithTimeout(context.Background(), 2*time.Second)
			_ = w.jobClient.StopAndCancel(hardCtx)
			cancelHard()
			select {
			case <-startResult:
			case <-time.After(2 * time.Second):
			}
			stopListeners()
			listeners.Wait()
			_ = w.adminServer.Close()
			w.drainAdminResult(adminResult)
			return nil
		}
	}

	var errs []error
	adminExited := false
	select {
	case <-ctx.Done():
	case err := <-adminResult:
		adminExited = true
		if err != nil {
			errs = append(errs, fmt.Errorf("worker admin server: %w", err))
		}
	}

	// Signal shutdown immediately: mark not ready, stop fetching new jobs and
	// interrupt broker listeners before draining admin connections.
	w.draining.Store(true)
	stopListeners()

	timeout := w.cfg.ShutdownTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	cancelBudget := min(2*time.Second, timeout/4)
	if cancelBudget <= 0 {
		cancelBudget = timeout / 2
	}
	graceTimeout := timeout - cancelBudget
	if graceTimeout <= 0 {
		graceTimeout = timeout / 2
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	graceCtx, cancelGrace := context.WithTimeout(context.Background(), graceTimeout)
	defer cancelGrace()

	var mu sync.Mutex
	addErr := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}

	var shutdownWG sync.WaitGroup
	if !adminExited {
		shutdownWG.Add(1)
		go func() {
			defer shutdownWG.Done()
			if err := w.adminServer.Shutdown(shutdownCtx); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					_ = w.adminServer.Close()
				}
				addErr(err)
			}
			select {
			case err := <-adminResult:
				if err != nil {
					addErr(fmt.Errorf("worker admin server: %w", err))
				}
			case <-shutdownCtx.Done():
			}
		}()
	}

	shutdownWG.Add(1)
	go func() {
		defer shutdownWG.Done()
		listeners.Wait()
	}()

	if w.jobClient != nil {
		shutdownWG.Add(1)
		go func() {
			defer shutdownWG.Done()
			if err := w.jobClient.Stop(graceCtx); err != nil {
				w.logger.Warn("worker jobs did not drain before shutdown deadline", "error_class", "shutdown_timeout")
				if cancelErr := w.jobClient.StopAndCancel(shutdownCtx); cancelErr != nil {
					addErr(fmt.Errorf("cancel worker jobs: %w", cancelErr))
				}
			}
		}()
	}

	allDone := make(chan struct{})
	go func() {
		shutdownWG.Wait()
		close(allDone)
	}()
	select {
	case <-allDone:
	case <-shutdownCtx.Done():
		_ = w.adminServer.Close()
		addErr(errors.New("worker shutdown did not complete before timeout"))
		select {
		case <-allDone:
		case <-time.After(250 * time.Millisecond):
		}
	}
	w.logger.Info("worker stopped")
	mu.Lock()
	defer mu.Unlock()
	return errors.Join(errs...)
}

func (w *workerHost) drainAdminResult(adminResult <-chan error) {
	select {
	case err := <-adminResult:
		if err != nil {
			w.logger.Warn("worker admin server stopped", "error_class", "admin_failed")
		}
	case <-time.After(2 * time.Second):
	}
}

func (w *workerHost) runSubscription(ctx context.Context, subscription rabbit.Subscription) {
	logger := w.logger.With("app", subscription.App)
	backoff := 100 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		consumer, err := rabbit.NewConsumer(ctx, rabbit.ConsumerConfig{
			Config:      w.rabbit,
			Queue:       subscription.Queue,
			RoutingKeys: subscription.RoutingKeys,
			Logger:      logger,
			Metrics:     w.rabbitMetrics,
		}, subscription.Handler)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Warn("worker listener connect failed",
				"queue", subscription.Queue,
				"error_class", "connect_failed",
			)
			if !waitWorkerBackoff(ctx, &backoff) {
				return
			}
			continue
		}
		logger.Info("worker listener started", "queue", subscription.Queue)
		err = consumer.Run(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Warn("worker listener stopped",
				"queue", subscription.Queue,
				"error_class", "listener_failed",
			)
		}
		if !waitWorkerBackoff(ctx, &backoff) {
			return
		}
	}
}

func waitWorkerBackoff(ctx context.Context, backoff *time.Duration) bool {
	timer := time.NewTimer(*backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
	}
	*backoff *= 2
	if *backoff > 2*time.Second {
		*backoff = 2 * time.Second
	}
	return true
}
