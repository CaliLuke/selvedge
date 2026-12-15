package selvedge

import (
	"context"
	"fmt"
	"io/fs"
	"time"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/hooks"
	"github.com/CaliLuke/selvedge/internal/replay"
)

// Option configures an App or Producer. See OpenProducer for applicable options.
type Option func(*appConfig)

// appConfig holds the configuration for an App.
type appConfig struct {
	maxPollInterval         time.Duration
	lease                   replay.LeaseConfig
	clock                   func() time.Time
	waitPollInterval        time.Duration
	maxConcurrentActivities int
	activityPollInterval    time.Duration
	activityQueues          []string
	// Database
	databaseURL string
	open        backend.Open

	// Service identity
	serviceName string
	workerID    string

	// PostgreSQL LISTEN/NOTIFY
	useListenNotify      *bool         // nil = auto-detect, true = force enable, false = force disable
	notifyReconnectDelay time.Duration // Delay before reconnecting after connection failure

	// Background task intervals
	timerCheckInterval         time.Duration
	workflowResumptionInterval time.Duration

	// Concurrency control
	maxConcurrentResumptions int
	maxConcurrentTimers      int

	// Batch sizes for background tasks
	maxWorkflowsPerBatch int
	maxTimersPerBatch    int

	// Leader election configuration
	leaderHeartbeatInterval time.Duration
	leaderLeaseDuration     time.Duration

	// Hooks
	hooks hooks.WorkflowHooks

	// Shutdown
	shutdownTimeout time.Duration

	// Migration settings
	autoMigrate  bool  // Whether to run migrations on startup (default: true)
	migrationsFS fs.FS // Optional custom migrations filesystem
}

// defaultConfig returns the default configuration.
func defaultConfig() *appConfig {
	return &appConfig{
		databaseURL:                "file:selvedge.db",
		maxPollInterval:            time.Minute,
		waitPollInterval:           time.Second,
		maxConcurrentActivities:    10,
		activityPollInterval:       time.Second,
		lease:                      replay.DefaultLeaseConfig(),
		serviceName:                "selvedge-service",
		useListenNotify:            nil, // auto-detect
		notifyReconnectDelay:       60 * time.Second,
		timerCheckInterval:         10 * time.Second,
		workflowResumptionInterval: 1 * time.Second,
		maxConcurrentResumptions:   10,
		maxConcurrentTimers:        10,
		maxWorkflowsPerBatch:       100,
		maxTimersPerBatch:          100,
		leaderHeartbeatInterval:    15 * time.Second,
		leaderLeaseDuration:        45 * time.Second,
		shutdownTimeout:            30 * time.Second,
		hooks:                      &hooks.NoOpHooks{},
		autoMigrate:                true,
	}
}

// WithBackend uses a custom persistence factory for an App or Producer.
// The last WithBackend or WithDatabase wins. SQL migration and notification
// options apply to the built-in stores only.
func WithBackend(open backend.Open) Option {
	return func(c *appConfig) {
		c.databaseURL = ""
		c.open = open
		if open == nil {
			c.open = func(context.Context) (backend.Store, error) { return nil, fmt.Errorf("nil backend factory") }
		}
	}
}

// WithDatabase sets the database connection URL.
// Supported formats:
//   - SQLite: "file:path/to/db.db" or "sqlite://path/to/db.db"
//   - PostgreSQL: "postgres://user:pass@host:port/dbname"
func WithDatabase(url string) Option {
	return func(c *appConfig) {
		c.databaseURL = url
		c.open = nil
	}
}

// WithAutoMigrate enables or disables automatic database migrations on startup.
//
// When enabled (default), selvedge will automatically apply pending dbmate-compatible
// migrations from the embedded internal/migrations/sql/ directory during App.Start
// or OpenProducer.
//
// This is compatible with the dbmate CLI tool and uses the same schema_migrations
// table for tracking applied migrations.
//
// Set to false if you prefer to manage migrations manually using dbmate CLI:
//
//	dbmate -d internal/migrations/sql/sqlite up
func WithAutoMigrate(enabled bool) Option {
	return func(c *appConfig) {
		c.autoMigrate = enabled
	}
}

// WithMigrationsFS sets a custom filesystem for database migrations.
//
// By default, selvedge uses embedded migrations from internal/migrations/sql/.
// Use this option to provide custom migrations from a different source.
//
// The filesystem should contain subdirectories for each database type:
//   - sqlite/
//   - postgresql/
//
// Each subdirectory should contain .sql files in dbmate format with
// -- migrate:up and -- migrate:down sections.
func WithMigrationsFS(migrationsFS fs.FS) Option {
	return func(c *appConfig) {
		c.migrationsFS = migrationsFS
	}
}

// WithServiceName sets the service name for identification.
func WithServiceName(name string) Option {
	return func(c *appConfig) {
		c.serviceName = name
	}
}

// WithWorkerID sets a custom worker ID.
// If not set, a UUID will be generated.
func WithWorkerID(id string) Option {
	return func(c *appConfig) {
		c.workerID = id
	}
}

// WithLease configures execution leases. Start rejects unsafe configurations.
func WithLease(ttl, renewInterval, margin, maxSkew time.Duration) Option {
	return func(c *appConfig) {
		c.lease = replay.LeaseConfig{TTL: ttl, RenewInterval: renewInterval, Margin: margin, MaxSkew: maxSkew}
	}
}

// WithTimerCheckInterval sets the interval for checking expired timers.
func WithTimerCheckInterval(d time.Duration) Option {
	return func(c *appConfig) {
		c.timerCheckInterval = d
	}
}

// WithHooks sets the workflow lifecycle hooks. A nil value installs NoOpHooks,
// replacing any hooks configured by earlier options.
func WithHooks(h hooks.WorkflowHooks) Option {
	return func(c *appConfig) {
		c.hooks = h
		if h == nil {
			c.hooks = &hooks.NoOpHooks{}
		}
	}
}

// WithShutdownTimeout bounds each App or Producer Shutdown call's wait for cleanup.
// Expiry returns ErrShutdownInterrupted wrapping context.DeadlineExceeded; cleanup
// continues independently. The duration must be positive.
func WithShutdownTimeout(d time.Duration) Option {
	return func(c *appConfig) {
		c.shutdownTimeout = d
	}
}

// WithWorkflowResumptionInterval sets the interval for the workflow resumption task.
// This task finds runnable workflows and expired leases, then dispatches them. This is essential for load balancing in multi-worker environments.
// Default: 1 second.
func WithWorkflowResumptionInterval(d time.Duration) Option {
	return func(c *appConfig) {
		c.workflowResumptionInterval = d
	}
}

// WithMaxConcurrentResumptions sets the maximum number of concurrent workflow resumptions.
// This limits goroutine spawning in background tasks to prevent resource exhaustion.
// Default: 10.
func WithMaxConcurrentResumptions(n int) Option {
	return func(c *appConfig) {
		if n > 0 {
			c.maxConcurrentResumptions = n
		}
	}
}

// WithMaxConcurrentTimers sets the maximum number of concurrent timer handlers.
// Default: 10.
func WithMaxConcurrentTimers(n int) Option {
	return func(c *appConfig) {
		if n > 0 {
			c.maxConcurrentTimers = n
		}
	}
}

// WithLeaderHeartbeatInterval sets the interval for leader election heartbeat.
// The leader will renew its lease at this interval.
// Default: 15 seconds.
func WithLeaderHeartbeatInterval(d time.Duration) Option {
	return func(c *appConfig) {
		if d > 0 {
			c.leaderHeartbeatInterval = d
		}
	}
}

// WithLeaderLeaseDuration sets the duration for which a leader holds its lease.
// Should be at least 3x the heartbeat interval to allow for missed heartbeats.
// Default: 45 seconds.
func WithLeaderLeaseDuration(d time.Duration) Option {
	return func(c *appConfig) {
		if d > 0 {
			c.leaderLeaseDuration = d
		}
	}
}

// WithListenNotify configures PostgreSQL LISTEN/NOTIFY usage.
// - nil (default): auto-detect based on database URL (enabled for PostgreSQL)
// - true: force enable (fails if not PostgreSQL)
// - false: force disable (use polling only)
func WithListenNotify(enabled *bool) Option {
	return func(c *appConfig) {
		c.useListenNotify = enabled
	}
}

// WithNotifyReconnectDelay sets the delay before reconnecting
// after a LISTEN/NOTIFY connection failure. Default: 60 seconds.
func WithNotifyReconnectDelay(d time.Duration) Option {
	return func(c *appConfig) {
		c.notifyReconnectDelay = d
	}
}

// WithMaxWorkflowsPerBatch sets the maximum number of workflows
// to process per polling cycle. Default: 100.
func WithMaxWorkflowsPerBatch(n int) Option {
	return func(c *appConfig) {
		if n > 0 {
			c.maxWorkflowsPerBatch = n
		}
	}
}

// WithMaxTimersPerBatch sets the maximum number of timers
// to process per polling cycle. Default: 100.
func WithMaxTimersPerBatch(n int) Option {
	return func(c *appConfig) {
		if n > 0 {
			c.maxTimersPerBatch = n
		}
	}
}

// WithMaxConcurrentActivities bounds the number of background activity attempts.
func WithMaxConcurrentActivities(n int) Option {
	return func(c *appConfig) {
		if n > 0 {
			c.maxConcurrentActivities = n
		}
	}
}

// WithActivityPollInterval sets the base activity poll interval before adaptive backoff.
func WithActivityPollInterval(d time.Duration) Option {
	return func(c *appConfig) {
		if d > 0 {
			c.activityPollInterval = d
		}
	}
}

// WithWaitPollInterval sets the completion wait fallback interval (default one second).
// Nonpositive values leave the configured interval unchanged.
func WithWaitPollInterval(d time.Duration) Option {
	return func(c *appConfig) {
		if d > 0 {
			c.waitPollInterval = d
		}
	}
}

// WithMaxPollInterval caps workflow and activity polling delays, including jitter.
// The default is one minute. Nonpositive values leave the configured cap unchanged.
func WithMaxPollInterval(d time.Duration) Option {
	return func(c *appConfig) {
		if d > 0 {
			c.maxPollInterval = d
		}
	}
}

// WithActivityQueues restricts workers and inline attempts to these queues.
// Without this option an App serves every queue; an empty list serves none.
func WithActivityQueues(queues ...string) Option {
	return func(c *appConfig) { c.activityQueues = append([]string{}, queues...) }
}

// validate rejects values that would panic a background timer or spin a poller.
func (c *appConfig) validateLifecycle() error {
	if c.shutdownTimeout <= 0 {
		return fmt.Errorf("shutdown timeout must be positive")
	}
	return nil
}

func (c *appConfig) validate() error {
	if err := c.validateLifecycle(); err != nil {
		return err
	}
	for _, setting := range []struct {
		name  string
		value time.Duration
	}{
		{"timer check interval", c.timerCheckInterval},
		{"workflow resumption interval", c.workflowResumptionInterval},
		{"notification reconnect delay", c.notifyReconnectDelay},
	} {
		if setting.value <= 0 {
			return fmt.Errorf("%s must be positive", setting.name)
		}
	}
	return c.lease.Validate()
}
