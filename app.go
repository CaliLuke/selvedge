package selvedge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/semaphore"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/hooks"
	"github.com/CaliLuke/selvedge/internal/ctxerr"
	"github.com/CaliLuke/selvedge/internal/migrations"
	"github.com/CaliLuke/selvedge/internal/notify"
	"github.com/CaliLuke/selvedge/internal/replay"
	"github.com/CaliLuke/selvedge/internal/storage"
)

// App is the main entry point for Selvedge.
// It manages workflow execution, storage, and background tasks.
type App struct {
	config  *appConfig
	storage backend.Store
	hooks   hooks.WorkflowHooks
	engine  *replay.Engine

	// PostgreSQL LISTEN/NOTIFY listener (if enabled)
	notifyListener   *notify.Listener
	localUnsubscribe func()
	waitMu           sync.Mutex
	waiters          map[string]map[chan struct{}]struct{}

	activities        map[string]activityDefinition
	activitiesMu      sync.RWMutex
	activityWakeEvent chan struct{}
	activitySem       *semaphore.Weighted

	// Registered workflows
	workflows   map[string]any
	workflowsMu sync.RWMutex

	// Workflow runners (workflow name → runner function)
	workflowRunners   map[string]replay.WorkflowRunner
	workflowRunnersMu sync.RWMutex

	// Background task management
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Concurrency control semaphores
	resumptionSem *semaphore.Weighted
	timerSem      *semaphore.Weighted

	// NOTIFY wake event channels for adaptive backoff
	resumeWakeEvent chan struct{}

	// Leader election state
	isLeader           atomic.Bool
	leaderCtx          context.Context
	leaderCancel       context.CancelFunc
	leaderTasksRunning bool
	leaderMu           sync.Mutex

	// State
	initialized bool
	running     bool
	closed      atomic.Bool
	shutdown    *appShutdown
	mu          sync.Mutex
}

// NewApp creates a new Selvedge application.
func NewApp(opts ...Option) *App {
	config := defaultConfig()
	for _, opt := range opts {
		opt(config)
	}

	// Generate worker ID if not set
	if config.workerID == "" {
		config.workerID = uuid.New().String()
	}

	return &App{
		config:            config,
		activities:        make(map[string]activityDefinition),
		activityWakeEvent: make(chan struct{}, 1),
		activitySem:       semaphore.NewWeighted(int64(config.maxConcurrentActivities)),
		hooks:             config.hooks,
		workflows:         make(map[string]any),
		workflowRunners:   make(map[string]replay.WorkflowRunner),
		resumptionSem:     semaphore.NewWeighted(int64(config.maxConcurrentResumptions)),
		timerSem:          semaphore.NewWeighted(int64(config.maxConcurrentTimers)),
		resumeWakeEvent:   make(chan struct{}, 1),
	}
}

// Start initializes the application and starts background tasks.
func (a *App) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.running {
		return fmt.Errorf("app already running")
	}
	if a.shutdown != nil {
		select {
		case <-a.shutdown.done:
			a.shutdown = nil
		default:
			return fmt.Errorf("app is shutting down")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.config.validate(); err != nil {
		return err
	}

	// Create cancellable context
	a.ctx, a.cancel = context.WithCancel(ctx)

	// A prior lifecycle already closed its handle. Failed opens must not close it twice.
	a.storage = nil
	if err := a.initStorage(); err != nil {
		a.closed.Store(true)
		a.cancel()
		if a.storage != nil {
			_ = a.storage.Close()
			a.storage = nil
		}
		return fmt.Errorf("failed to initialize storage: %w", err)
	}
	a.closed.Store(false)

	// Subscribe before dispatch starts so commits from other Apps wake this one.
	if a.config.open == nil {
		a.localUnsubscribe = storage.SubscribeLocal(a.config.databaseURL, func(n storage.LocalNotification) {
			if n.Closed {
				a.wakeWaiters(n.InstanceID)
			} else {
				a.wakeDispatcher()
			}
		})
	}
	// Start background tasks
	a.startBackgroundTasks()

	a.running = true
	a.initialized = true
	return nil
}

// Shutdown gracefully shuts down the application. Concurrent and repeated calls
// wait for the same cleanup operation. Cancellation or WithShutdownTimeout returns
// an error matching ErrShutdownInterrupted and the context error; cleanup continues.
// Call again to observe completion and the final cleanup error (if any). A completed
// cleanup takes precedence over caller cancellation. Start begins a new lifecycle
// after cleanup completes, so observe the old cleanup result before restarting.
func (a *App) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	shutdown := a.shutdown
	if shutdown == nil {
		if !a.running {
			a.mu.Unlock()
			return nil
		}
		shutdown = &appShutdown{done: make(chan struct{})}
		a.shutdown = shutdown
		a.running = false
		a.closed.Store(true)
		if a.cancel != nil {
			a.cancel()
		}
		go a.finishShutdown(shutdown)
	}
	a.mu.Unlock()

	return shutdown.wait(ctx, a.config.shutdownTimeout)
}

func (a *App) finishShutdown(shutdown *appShutdown) {
	defer close(shutdown.done)
	if a.localUnsubscribe != nil {
		a.localUnsubscribe()
	}
	if a.notifyListener != nil {
		if err := a.notifyListener.Stop(context.Background()); err != nil {
			slog.Debug("error stopping LISTEN/NOTIFY listener", "error", err)
		}
	}
	a.wg.Wait()
	if a.storage == nil {
		return
	}

	// Releases must commit before waking other workers, even after caller timeout.
	notifyCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	a.storage.NotifyRunnable(notifyCtx)
	cancel()
	if a.isLeader.Load() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := a.storage.ReleaseSystemLock(releaseCtx, "selvedge_leader", a.config.workerID); err != nil {
			slog.Debug("failed to release leader lock on shutdown", "error", err)
		}
		cancel()
		a.isLeader.Store(false)
	}
	if err := a.storage.Close(); err != nil {
		shutdown.err = fmt.Errorf("failed to close storage: %w", err)
	}
}

// initStorage initializes the storage backend.
func (a *App) initStorage() error {
	if err := a.config.lease.Validate(); err != nil {
		return err
	}
	if err := a.openStorage(a.ctx, true); err != nil {
		return err
	}
	a.engine = replay.NewEngine(a.storage, a.hooks, a.config.workerID, errorCodec{})
	return a.engine.ConfigureLease(a.config.lease, nil)
}

// openStorage shares persistence setup without starting execution services.
func (a *App) openStorage(ctx context.Context, listener bool) error {
	if a.config.open != nil {
		store, err := a.config.open(ctx)
		if err != nil {
			return err
		}
		if store == nil {
			return fmt.Errorf("backend returned nil store")
		}
		a.storage = store
		return ctx.Err()
	}
	return a.openSQL(ctx, listener)
}

func (a *App) openSQL(ctx context.Context, listener bool) error {
	if a.config.databaseURL == "" {
		a.config.databaseURL = "selvedge.db"
	}

	// Determine storage type based on URL
	url := a.config.databaseURL
	isPostgres := len(url) >= 8 && url[:8] == "postgres"

	var sqlStore storage.Storage
	switch {
	case isPostgres:
		// PostgreSQL
		pgStorage, err := storage.NewPostgresStorage(url)
		if err != nil {
			return fmt.Errorf("failed to create PostgreSQL storage: %w", err)
		}
		sqlStore = pgStorage

		// Configure LISTEN/NOTIFY if enabled
		if a.shouldEnableListenNotify(isPostgres) {
			pgStorage.SetNotifyEnabled(true)
			if listener {
				a.initNotifyListener(url)
			}
		}
	default:
		// Default to SQLite
		sqliteStorage, err := storage.NewSQLiteStorageContext(ctx, url)
		if err != nil {
			return fmt.Errorf("failed to create SQLite storage: %w", err)
		}
		sqlStore = sqliteStorage
	}

	a.storage = sqlStore
	db := sqlStore.DB()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}

	// Run automatic migrations if enabled
	if a.config.autoMigrate {
		dbType, err := migrations.DetectDBType(url)
		if err != nil {
			slog.Warn("could not detect database type for migrations", "error", err)
		} else {
			// Use custom migrations FS if provided, otherwise use embedded migrations
			migrationsFS := a.config.migrationsFS
			if migrationsFS == nil {
				migrationsFS = EmbeddedMigrationsFS()
			}

			applied, err := migrations.ApplyMigrations(ctx, db, dbType, migrationsFS)
			if err != nil {
				return fmt.Errorf("failed to apply migrations: %w", err)
			}
			if len(applied) > 0 {
				slog.Info("applied database migrations",
					"count", len(applied),
					"versions", applied,
					"db_type", dbType)
			}
		}
	}

	return ctx.Err()
}

// shouldEnableListenNotify determines if LISTEN/NOTIFY should be enabled.
// Returns true if:
//   - useListenNotify is explicitly set to true, or
//   - useListenNotify is nil (auto-detect) and isPostgres is true
func (a *App) shouldEnableListenNotify(isPostgres bool) bool {
	if a.config.useListenNotify != nil {
		return *a.config.useListenNotify
	}
	// Auto-detect: enable for PostgreSQL by default
	return isPostgres
}

// initNotifyListener initializes the PostgreSQL LISTEN/NOTIFY listener.
func (a *App) initNotifyListener(connString string) {
	a.notifyListener = notify.NewListener(
		connString,
		notify.WithReconnectDelay(a.config.notifyReconnectDelay),
	)

	// Register notification handlers
	a.notifyListener.OnNotification(notify.ChannelWorkflowResumable, a.handleWorkflowResumableNotify)
	a.notifyListener.OnNotification(notify.ChannelTimerExpired, a.handleTimerExpiredNotify)
	a.notifyListener.OnNotification(notify.ChannelWorkflowClosed, func(_ context.Context, _ notify.NotifyChannel, id string) { a.wakeWaiters(id) })
	a.notifyListener.OnNotification(notify.ChannelActivityTask, func(context.Context, notify.NotifyChannel, string) { a.wakeActivityWorkers() })

	slog.Info("PostgreSQL LISTEN/NOTIFY configured",
		"reconnect_delay", a.config.notifyReconnectDelay)
}

// handleWorkflowResumableNotify handles workflow resumable notifications.
func (a *App) handleWorkflowResumableNotify(ctx context.Context, channel notify.NotifyChannel, payload string) {
	n, err := notify.ParseWorkflowNotification(payload)
	if err != nil {
		slog.Debug("failed to parse workflow notification", "payload", payload, "error", err)
		return
	}

	slog.Debug("received workflow resumable notification", "instance_id", n.InstanceID)

	a.wakeDispatcher()
}

// handleTimerExpiredNotify handles timer expired notifications.
func (a *App) handleTimerExpiredNotify(ctx context.Context, channel notify.NotifyChannel, payload string) {
	// Timer notifications are informational - the timer check loop will pick them up
	// We just log for debugging
	slog.Debug("received timer notification", "payload", payload)
}

// addJitter adds random jitter (±25%) to a duration to prevent thundering herd.
// This helps distribute load when multiple workers start simultaneously.
func addJitter(d time.Duration) time.Duration {
	const jitterPercent = 0.25
	// Generate a factor between (1 - jitterPercent) and (1 + jitterPercent)
	factor := 1.0 + jitterPercent*(2*rand.Float64()-1)
	delay := float64(d) * factor
	if delay >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return max(time.Nanosecond, time.Duration(delay))
}

// calculateBackoff computes exponential backoff with max cap.
// Used for adaptive polling when no work is available.
func calculateBackoff(base time.Duration, consecutiveEmpty int, maxBackoff time.Duration) time.Duration {
	if consecutiveEmpty == 0 {
		return base
	}
	exp := min(consecutiveEmpty, 5) // Cap exponent to prevent overflow
	backoff := float64(base) * math.Pow(2, float64(exp))
	if backoff >= float64(maxBackoff) {
		return maxBackoff
	}
	return time.Duration(backoff)
}

// addJitterFraction adds random jitter as a fraction of the duration.
// A positive fraction adds up to that fraction of d; a negative one subtracts it.
func addJitterFraction(d time.Duration, jitterFraction float64) time.Duration {
	jitter := time.Duration(rand.Float64() * float64(d) * jitterFraction)
	return d + jitter
}

// cappedPollDelay spreads wake-ups even at the cap by jittering downward by up to 30%.
func cappedPollDelay(base time.Duration, empty int, maxDelay time.Duration) time.Duration {
	delay := min(calculateBackoff(base, empty, maxDelay), maxDelay)
	return addJitterFraction(delay, -0.3)
}

// startBackgroundTasks starts all background goroutines.
func (a *App) startBackgroundTasks() {
	// Start PostgreSQL LISTEN/NOTIFY listener if configured
	if a.notifyListener != nil {
		if err := a.notifyListener.Start(a.ctx); err != nil {
			slog.Error("failed to start LISTEN/NOTIFY listener", "error", err)
		}
	}

	// Leader election loop (all workers participate)
	a.wg.Add(1)
	go a.runLeaderElection()

	// Workflow resumption (all workers - uses execution leases for coordination)
	a.wg.Add(1)
	go a.runWorkflowResumption()

	a.wg.Add(1)
	go a.runActivityWorkers()

	// Leader-only timer checks are started dynamically
	// when this worker becomes the leader via runLeaderElection().
}

// runLeaderElection periodically tries to become the leader.
// Only the leader runs certain background tasks to reduce DB load.
func (a *App) runLeaderElection() {
	defer a.wg.Done()

	// Try to acquire leadership immediately on startup
	a.tryAcquireLeadership()

	ticker := time.NewTicker(addJitter(a.config.leaderHeartbeatInterval))
	defer ticker.Stop()

	for {
		select {
		case <-a.ctx.Done():
			a.stopLeaderTasks()
			return
		case <-ticker.C:
			a.tryAcquireLeadership()
		}
	}
}

// tryAcquireLeadership attempts to acquire or renew leadership.
func (a *App) tryAcquireLeadership() {
	if a.storage == nil {
		return
	}

	wasLeader := a.isLeader.Load()

	acquired, err := a.storage.TryAcquireSystemLock(
		a.ctx,
		"selvedge_leader",
		a.config.workerID,
		a.config.leaderLeaseDuration,
	)
	if err != nil {
		if !ctxerr.IsTermination(a.ctx, err) {
			slog.Error("leader election error", "error", err)
		}
		return
	}

	if acquired && !wasLeader {
		// Became leader - start leader-only tasks
		slog.Info("became leader", "worker_id", a.config.workerID)
		a.isLeader.Store(true)
		a.startLeaderOnlyTasks()
	} else if !acquired && wasLeader {
		// Lost leadership - stop leader-only tasks
		slog.Info("lost leadership", "worker_id", a.config.workerID)
		a.isLeader.Store(false)
		a.stopLeaderTasks()
	}
}

// startLeaderOnlyTasks starts tasks that should only run on the leader.
func (a *App) startLeaderOnlyTasks() {
	a.leaderMu.Lock()
	defer a.leaderMu.Unlock()

	if a.leaderTasksRunning {
		return
	}

	// Create a cancellable context for leader tasks
	a.leaderCtx, a.leaderCancel = context.WithCancel(a.ctx)
	a.leaderTasksRunning = true

	// Timer check
	a.wg.Add(1)
	go a.runTimerCheckWithContext(a.leaderCtx)

	slog.Debug("started leader-only tasks")
}

// stopLeaderTasks stops all leader-only tasks.
func (a *App) stopLeaderTasks() {
	a.leaderMu.Lock()
	defer a.leaderMu.Unlock()

	if !a.leaderTasksRunning {
		return
	}

	if a.leaderCancel != nil {
		a.leaderCancel()
		a.leaderCancel = nil
	}
	a.leaderTasksRunning = false

	slog.Debug("stopped leader-only tasks")
}

// runTimerCheckWithContext periodically checks for expired timers with a cancellable context.
func (a *App) runTimerCheckWithContext(ctx context.Context) {
	defer a.wg.Done()

	ticker := time.NewTicker(addJitter(a.config.timerCheckInterval))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.checkActivityTimeouts(ctx); err != nil && !ctxerr.IsTermination(ctx, err) {
				slog.Error("error checking activity timeouts", "error", err)
			}
			if err := a.checkExpiredTimers(); err != nil && !ctxerr.IsTermination(a.ctx, err) {
				slog.Error("error checking expired timers", "error", err)
			}
		}
	}
}

// checkExpiredTimers processes expired timers.
func (a *App) checkExpiredTimers() error {
	if a.storage == nil {
		return nil
	}

	timers, err := a.storage.FindExpiredTimers(a.ctx, a.config.maxTimersPerBatch)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	for _, timer := range timers {
		if a.ctx.Err() != nil {
			break
		}

		if err := a.timerSem.Acquire(a.ctx, 1); err != nil {
			break
		}

		wg.Add(1)
		go func(timer *backend.TimerSubscription) {
			defer wg.Done()
			defer a.timerSem.Release(1)

			if err := a.handleExpiredTimer(timer); err != nil {
				if !ctxerr.IsTermination(a.ctx, err) {
					slog.Error("error handling timer", "timer_id", timer.TimerID, "error", err)
				}
			}
		}(timer)
	}

	wg.Wait()
	return nil
}

// handleExpiredTimer handles a single expired timer.
func (a *App) handleExpiredTimer(timer *backend.TimerSubscription) error {
	instance, err := a.storage.GetInstance(a.ctx, timer.InstanceID)
	if err != nil {
		return err
	}
	workflowName := ""
	if instance != nil {
		workflowName = instance.WorkflowName
	}
	if err := a.storage.FireTimer(a.ctx, timer); err != nil {
		return err
	}
	a.config.hooks.OnTimerFired(a.ctx, hooks.TimerFiredInfo{
		InstanceID: timer.InstanceID, WorkflowName: workflowName, TimerID: timer.TimerID, FiredAt: time.Now(),
	})
	a.wakeDispatcher()
	return nil
}

// registerWorkflowWithRunner registers a workflow with its runner function.
// The runner bridges the generic workflow to the replay engine.
func (a *App) registerWorkflowWithRunner(name string, workflow any, runner replay.WorkflowRunner) {
	a.workflowsMu.Lock()
	a.workflows[name] = workflow
	a.workflowsMu.Unlock()

	a.workflowRunnersMu.Lock()
	a.workflowRunners[name] = runner
	a.workflowRunnersMu.Unlock()
}

// startWorkflow starts a new workflow instance.
func (a *App) startWorkflow(ctx context.Context, workflowName string, input any, opts *startOptions) (string, error) {
	s := a.Backend()
	if a.closed.Load() || s == nil {
		return "", fmt.Errorf("%w: %w", ErrWorkflowStartRejected, ErrAppNotStarted)
	}
	if workflowName == "" || len(workflowName) > 255 {
		return "", fmt.Errorf("%w: workflow name must contain 1 to 255 bytes", ErrWorkflowStartRejected)
	}
	// Generate instance ID if not provided
	instanceID := opts.instanceID
	if instanceID == "" {
		instanceID = uuid.New().String()
	}

	// Serialize input
	inputData, err := encodeWorkflowInput(input)
	if err != nil {
		return "", fmt.Errorf("%w: failed to serialize input: %w", ErrWorkflowStartRejected, err)
	}

	// Create instance in storage
	now := time.Now()
	instance := &backend.WorkflowInstance{
		InstanceID:   instanceID,
		WorkflowName: workflowName,
		Status:       backend.StatusRunning,
		InputData:    inputData,
		StartedAt:    now,
		UpdatedAt:    now,
	}

	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("%w: %w", ErrWorkflowStartRejected, err)
	}
	if err := s.CreateInstance(ctx, instance); err != nil {
		return "", fmt.Errorf("failed to create instance: %w", err)
	}

	// Call hook
	a.hooks.OnWorkflowStart(ctx, hooks.WorkflowStartInfo{
		InstanceID:   instanceID,
		WorkflowName: workflowName,
		InputData:    input,
		StartTime:    now,
	})

	a.wakeDispatcher()

	return instanceID, nil
}

// resumeWorkflow dispatches a registered workflow through the lease protocol.
func (a *App) resumeWorkflow(ctx context.Context, instanceID string) error {
	// Get the instance to find the workflow name
	instance, err := a.storage.GetInstance(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("failed to get instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("instance %s not found", instanceID)
	}

	// Get the runner for this workflow
	a.workflowRunnersMu.RLock()
	runner, ok := a.workflowRunners[instance.WorkflowName]
	a.workflowRunnersMu.RUnlock()

	if !ok {
		return fmt.Errorf("workflow %s not registered", instance.WorkflowName)
	}

	return a.engine.Run(ctx, instanceID, runner)
}

// GetInstance retrieves a workflow instance by ID.
func (a *App) GetInstance(ctx context.Context, instanceID string) (*backend.WorkflowInstance, error) {
	s := a.Backend()
	if a.closed.Load() || s == nil {
		return nil, ErrAppNotStarted
	}

	instance, err := s.GetInstance(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	if instance == nil {
		return nil, &WorkflowNotFoundError{InstanceID: instanceID}
	}

	return instance, nil
}

// FindInstances searches for workflow instances with input filters.
// This is a convenience method for searching workflows by their input data.
//
// The inputFilters parameter maps JSON paths to expected values:
//   - "customer.id" -> "12345" matches input like {"customer": {"id": "12345"}}
//   - "status" -> "active" matches input like {"status": "active"}
//
// Values are compared with exact match. Supported value types:
//   - string: Exact string match
//   - int/float64: Numeric comparison
//   - bool: Boolean comparison
//   - nil: Matches null values
//
// Example:
//
//	instances, err := app.FindInstances(ctx, map[string]any{
//	    "order.customer_id": "cust_123",
//	    "order.status": "pending",
//	})
func (a *App) FindInstances(ctx context.Context, inputFilters map[string]any) ([]*backend.WorkflowInstance, error) {
	return a.FindInstancesWithOptions(ctx, backend.ListInstancesOptions{
		InputFilters: inputFilters,
	})
}

// FindInstancesWithOptions searches for workflow instances with full options.
// Use this when you need pagination, status filters, or other advanced options
// in addition to input filters.
func (a *App) FindInstancesWithOptions(ctx context.Context, opts backend.ListInstancesOptions) ([]*backend.WorkflowInstance, error) {
	s := a.Backend()
	if a.closed.Load() || s == nil {
		return nil, ErrAppNotStarted
	}

	result, err := s.ListInstances(ctx, opts)
	if err != nil {
		return nil, err
	}

	return result.Instances, nil
}

// cancelWorkflow durably requests cancellation and wakes dispatch.
func (a *App) cancelWorkflow(ctx context.Context, instanceID, reason string) error {
	s := a.Backend()
	if a.closed.Load() || s == nil {
		return ErrAppNotStarted
	}
	status, err := s.RequestCancel(ctx, instanceID, reason)
	if errors.Is(err, backend.ErrInstanceNotFound) {
		return &WorkflowNotFoundError{InstanceID: instanceID}
	}
	if err != nil {
		return err
	}
	switch status {
	case backend.StatusCompleted, backend.StatusFailed:
		return &InstanceClosedError{InstanceID: instanceID, Status: status}
	case backend.StatusRunning:
		a.wakeDispatcher()
	}
	return nil
}

// Storage returns the legacy SQL storage handle, or nil for a non-SQL store.
// Use Backend for portable persistence operations.
func (a *App) Storage() storage.Storage {
	s, _ := a.Backend().(storage.Storage)
	return s
}

// Backend returns the current store. The App retains ownership of Close.
func (a *App) Backend() backend.Store {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.storage
}

// WorkerID returns the worker ID.
func (a *App) WorkerID() string {
	return a.config.workerID
}

// ========================================
// Workflow Resumption (Load Balancing)
// ========================================

// runWorkflowResumption periodically checks for workflows ready to be resumed.
// This task dispatches runnable workflows and recovers expired leases. This is essential for load
// balancing in multi-worker environments - any worker can pick up and resume
// the workflow, not just the one that delivered the message.
//
// Uses adaptive backoff to reduce DB load when no work is available.
func (a *App) runWorkflowResumption() {
	defer a.wg.Done()

	consecutiveEmpty := 0
	maxBackoff := a.config.maxPollInterval

	for {
		select {
		case <-a.ctx.Done():
			return
		default:
		}

		count, err := a.resumeResumableWorkflows()
		switch {
		case err != nil:
			if !ctxerr.IsTermination(a.ctx, err) {
				slog.Error("error resuming workflows", "error", err)
			}
			consecutiveEmpty++
		case count == 0:
			consecutiveEmpty++
		default:
			consecutiveEmpty = 0
		}

		// Calculate adaptive backoff
		waitTime := cappedPollDelay(a.config.workflowResumptionInterval, consecutiveEmpty, maxBackoff)

		// Wait with optional NOTIFY wake
		select {
		case <-a.resumeWakeEvent:
			consecutiveEmpty = 0
			slog.Debug("workflow resumption woken by NOTIFY")
		case <-time.After(waitTime):
		case <-a.ctx.Done():
			return
		}
	}
}

// resumeResumableWorkflows finds and resumes workflows that are ready.
// Returns the number of registered workflows dispatched and any error that occurred.
func (a *App) resumeResumableWorkflows() (int, error) {
	if a.storage == nil {
		return 0, nil
	}

	// Find runnable instances with free leases and orphaned expired leases.
	a.workflowRunnersMu.RLock()
	names := make([]string, 0, len(a.workflowRunners))
	for name := range a.workflowRunners {
		names = append(names, name)
	}
	a.workflowRunnersMu.RUnlock()
	workflows, err := a.storage.FindDispatchable(a.ctx, a.config.maxWorkflowsPerBatch, names...)
	if err != nil {
		return 0, fmt.Errorf("failed to find resumable workflows: %w", err)
	}

	if len(workflows) == 0 {
		return 0, nil
	}

	dispatched := 0
	for _, wf := range workflows {
		// Check context before acquiring semaphore
		if a.ctx.Err() != nil {
			break
		}

		// Acquire semaphore (blocks if at capacity)
		if err := a.resumptionSem.Acquire(a.ctx, 1); err != nil {
			// Context cancelled
			break
		}

		dispatched++
		a.wg.Add(1)
		go func(wf string) {
			defer a.wg.Done()
			defer a.resumptionSem.Release(1)

			// Error is expected when another worker picks up the workflow first
			if err := a.resumeWorkflow(a.ctx, wf); err == nil {
				a.wakeDispatcher()
			}
		}(wf)
	}

	return dispatched, nil
}

func (a *App) wakeDispatcher() {
	select {
	case a.resumeWakeEvent <- struct{}{}:
	default:
	}
}

// encodeWorkflowInput keeps byte-preserving submission explicit. Ordinary
// json.RawMessage retains the existing encoding/json marshaling behavior.
func encodeWorkflowInput(input any) ([]byte, error) {
	if encoded, ok := input.(encodedWorkflowInput); ok {
		if !json.Valid(encoded) {
			return nil, errors.New("input must be valid JSON")
		}
		return append([]byte(nil), encoded...), nil
	}
	return json.Marshal(input)
}
