// Package backend defines the durable operations required by the Selvedge runtime.
// Each operation must be concurrency safe and atomic, including all associated
// history, delivery, ownership and wakeup changes. Returned data is detached.
package backend

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"
)

// Open creates a ready-to-use store. Each call transfers one Close to its caller.
// The context governs startup only. The backend owns schema setup and migration.
type Open func(context.Context) (Store, error)

// Store is shared by producers, workers and replay. Notifications are best effort.
// Persist runnable state in the same commit as the mutation that caused it.
type Store interface {
	Close() error
	NotifyRunnable(context.Context)
	InstanceManager
	LeaseManager
	HistoryManager
	DeliveryManager
	ActivityTaskManager
	ChildManager
	SnapshotReader
	ReplayReader
	TimerSubscriptionManager
	SignalManager
	SystemLockManager
}

// ActivityTask is the durable input and current claim for one activity.
type ActivityTask struct {
	ID                                                    int64
	InstanceID, ActivityID                                string
	Seq                                                   int64
	ActivityName                                          string
	InputData                                             []byte
	Queue                                                 string
	Options                                               []byte
	MaxAttempts, Failures                                 int
	NotBeforeMS                                           int64
	LastError                                             []byte
	Status                                                string
	Attempts                                              int
	ClaimOwner                                            string
	ClaimEpoch                                            int64
	ClaimExpiresMS                                        *int64
	ScheduleToStartMS, StartToCloseMS, HeartbeatTimeoutMS int64
	ScheduleDeadlineMS, AttemptDeadlineMS                 *int64
	ClaimStarted                                          time.Time
}

// ActivityTimeout is a snapshot candidate for a fenced timeout write.
type ActivityTimeout struct {
	Task      *ActivityTask
	Kind      string
	Exhausted bool
}

// TaskFilter restricts claims to registered names and optionally served queues.
// Nil Queues serves all queues; an empty non-nil slice serves none.
type TaskFilter struct{ Names, Queues []string }

// TaskClaim identifies one activity attempt independently of the workflow lease.
type TaskClaim struct {
	TaskID                        int64
	InstanceID, ActivityID, Owner string
	Epoch                         int64
}

// Claim returns the attempt token stored on this task.
func (t *ActivityTask) Claim() TaskClaim {
	return TaskClaim{t.ID, t.InstanceID, t.ActivityID, t.ClaimOwner, t.ClaimEpoch}
}

// ActivityTaskManager persists and fences durable activity attempts.
type ActivityTaskManager interface {
	CancelActivityAtYield(context.Context, *Fence, string, string, string, []byte) (*HistoryEvent, error)
	ReserveActivity(context.Context, *Fence, int64, string, string, *ActivityTask) (*HistoryEvent, error)
	// ClaimActivityTasks requires registered names; a nil or empty filter claims nothing.
	ClaimActivityTasks(context.Context, string, time.Duration, int, TaskFilter) ([]*ActivityTask, error)
	ClaimActivityTask(context.Context, string, string, string, time.Duration, []string) (*ActivityTask, error)
	RenewActivityTask(context.Context, TaskClaim, time.Duration, bool) error
	CompleteActivityTask(context.Context, TaskClaim, HistoryEventType, []byte) error
	ReleaseActivityTask(context.Context, TaskClaim) error
	RetryActivityTask(context.Context, TaskClaim, []byte, time.Duration) error
	NextActivityDue(context.Context, TaskFilter) (time.Duration, bool, error)
	ListActivityTasks(context.Context, string) ([]*ActivityTask, error)
	FindActivityTimeouts(context.Context, int) ([]*ActivityTimeout, error)
	TimeoutActivityTask(context.Context, *ActivityTimeout, []byte) error
}

// ErrFenced means a write lacks the current instance lease token.
var ErrFenced = errors.New("execution fenced out")

// LeaseManager grants a distinct token to each execution using the store clock.
type LeaseManager interface {
	// AcquireLease grants a fresh epoch to a runnable unowned instance or an instance with an expired lease.
	AcquireLease(context.Context, string, string, time.Duration) (Fence, bool, error)
	// RenewLease extends an unexpired matching lease using the store clock.
	RenewLease(context.Context, Fence, time.Duration) (bool, error)
	// ReleaseLease clears a matching lease and preserves pending input; runnable also requests another dispatch.
	ReleaseLease(context.Context, Fence, bool) error
	// MarkRunnable marks a running instance for dispatch without changing ownership.
	MarkRunnable(context.Context, string) error
	// FindDispatchable lists runnable unowned instances and instances with expired leases.
	// A nil name filter includes all workflows; a non-nil empty filter includes none.
	FindDispatchable(context.Context, int, ...string) ([]string, error)
}

var (
	ErrInvalidSignalChannel = errors.New("signal channel must contain 1 to 255 bytes")
	ErrSignalNotAvailable   = errors.New("signal is absent, consumed, or belongs to another instance or channel")
)

// Status errors retain identity across the storage and public APIs.
var (
	ErrWorkflowAlreadyCompleted = errors.New("workflow already completed")
	ErrWorkflowAlreadyFailed    = errors.New("workflow already failed")
	ErrWorkflowAlreadyCancelled = errors.New("workflow already cancelled")
)

// InstanceClosedError reports the status that prevented signal ingress.
type InstanceClosedError struct {
	InstanceID string
	Status     WorkflowStatus
}

func (e *InstanceClosedError) Error() string {
	return fmt.Sprintf("workflow instance %q is closed (status %s)", e.InstanceID, e.Status)
}

func (e *InstanceClosedError) Unwrap() error { return ErrInstanceClosed }

// Is also matches the sentinel for this terminal status.
func (e *InstanceClosedError) Is(target error) bool {
	switch e.Status {
	case StatusCompleted:
		return target == ErrWorkflowAlreadyCompleted
	case StatusFailed:
		return target == ErrWorkflowAlreadyFailed
	case StatusCancelled:
		return target == ErrWorkflowAlreadyCancelled
	}
	return false
}

// Signal is one durable inbox entry. An empty ConsumedKey denotes a pending entry.
type Signal struct {
	ID                        int64
	InstanceID, Channel       string
	Payload                   []byte
	SentAt                    time.Time
	ConsumedKey               string
	DeliveredSeq, ConsumedSeq int64
}

// SignalManager persists and consumes the per-instance signal inbox.
type SignalManager interface {
	AppendSignal(ctx context.Context, instanceID, channel string, payload []byte) (int64, error)
	// NextSignal returns nil, nil when this channel has no unconsumed signal.
	NextSignal(ctx context.Context, instanceID, channel string) (*Signal, error)
}

const (
	HistoryChildCompleted   HistoryEventType = "ChildCompleted"
	HistoryChildFailed      HistoryEventType = "ChildFailed"
	HistoryChildCancelled   HistoryEventType = "ChildCancelled"
	HistoryChildStartFailed HistoryEventType = "ChildStartFailed"
)

// ChildReservation identifies the immutable child belonging to a command.
type ChildReservation struct {
	ChildID  string `json:"child_id"`
	Workflow string `json:"workflow"`
}

// ChildCancel records an explicit cancel at Seq, or a Get observation at zero.
// Record is the explicit child_cancel command; EventData is the cancellation envelope.
type ChildCancel struct {
	Seq                             int64
	Record                          *HistoryEvent
	ChildKey, ChildCommand, ChildID string
	EventData                       []byte
}

// ChildManager atomically connects child instances to their parent's history.
type ChildManager interface {
	StartChild(context.Context, *Fence, int64, string, string, *WorkflowInstance) (*HistoryEvent, error)
	CancelChild(context.Context, *Fence, *ChildCancel) (*HistoryEvent, error)
}

// SleepReservation holds immutable command metadata; EventData holds the winning observation.
type SleepReservation struct {
	ExpiresAt time.Time `json:"expires_at"`
}

// InstanceSnapshot is one consistent, detached view of an instance and its replay inputs.
type InstanceSnapshot struct {
	Instance        *WorkflowInstance
	CancelRequested bool
	History         []*HistoryEvent
	Signals         []SignalPosition
}

// SnapshotIndex freezes all mutable replay inputs in one read, including
// lifecycle rows (Seq == 0). Values are loaded by key after releasing the
// snapshot. Backends must keep completed values and reservations immutable.
type SnapshotIndex struct {
	Instance        *WorkflowInstance
	CancelRequested bool
	History         []HistoryEntry
	Signals         []SignalPosition
}

// SnapshotReader reads replay inputs without acquiring the workflow lease.
type SnapshotReader interface {
	// ReadSnapshotIndex returns nil for a missing instance. No transaction or
	// lock may remain open once the index is returned.
	ReadSnapshotIndex(context.Context, string) (*SnapshotIndex, error)
	// ReadSnapshot explicitly materializes a detached copy of all values.
	ReadSnapshot(context.Context, string) (*InstanceSnapshot, error)
}

type SignalRef struct {
	ID      int64
	Channel string
}
type SignalPosition struct {
	ID                        int64
	Channel                   string
	DeliveredSeq, ConsumedSeq int64
}
type DeliveryBatch struct {
	HistoryKeys []string
	Signals     []SignalRef
}
type HistoryFill struct {
	Key, Command string
	EventType    HistoryEventType
	EventData    []byte
}
type SignalConsume struct {
	ID                     int64
	Channel                string
	RequireDeliveredBefore int64
}
type TimerRetire struct{ Key string }
type ObservationCommit struct {
	Cancel     *ScopeCancel
	Seq        int64
	Batch      *DeliveryBatch
	DeliverAll bool
	Record     *HistoryEvent
	Fill       *HistoryFill
	Consume    *SignalConsume
	Retire     *TimerRetire
}
type ObservationResult struct {
	Stored    *HistoryEvent
	Delivered DeliveryBatch
}
type DeliveryManager interface {
	ArrivedUndelivered(context.Context, string) (*DeliveryBatch, error)
	DeliveredSignals(context.Context, string) ([]SignalPosition, error)
	CommitObservation(context.Context, *Fence, *ObservationCommit) (*ObservationResult, error)
}

var ErrDeliveryConflict = errors.New("delivery candidate is absent or already delivered")

// ScopeTarget identifies an already issued activity, timer, or child.
type ScopeTarget struct{ Key, Command, Kind string }
type ScopeCancel struct{ Targets []ScopeTarget }

// ErrInstanceNotFound indicates that an instance ID does not exist.
var ErrInstanceNotFound = errors.New("workflow instance not found")

// ErrInstanceClosed indicates that a close cannot change a terminal instance.
var ErrInstanceClosed = errors.New("workflow instance already closed")

// InstanceManager handles workflow instance CRUD operations.
type InstanceManager interface {
	// CreateInstance creates a new workflow instance.
	CreateInstance(ctx context.Context, instance *WorkflowInstance) error

	// GetInstance retrieves a workflow instance by ID.
	GetInstance(ctx context.Context, instanceID string) (*WorkflowInstance, error)

	// RequestCancel durably requests cancellation and wakes a running instance.
	RequestCancel(ctx context.Context, instanceID, reason string) (WorkflowStatus, error)

	// IsCancelRequested reports whether cancellation was requested.
	IsCancelRequested(ctx context.Context, instanceID string) (bool, error)

	// CloseInstance atomically closes a running instance under its execution fence.
	CloseInstance(ctx context.Context, f Fence, status WorkflowStatus, output []byte, closeEvent *HistoryEvent) error

	// UpdateInstanceActivity updates the current activity ID.
	UpdateInstanceActivity(ctx context.Context, instanceID string, activityID string) error

	// ListInstances lists workflow instances with optional filtering and pagination.
	// Returns PaginationResult with cursor-based pagination.
	ListInstances(ctx context.Context, opts ListInstancesOptions) (*PaginationResult, error)
}

// ListInstancesOptions defines options for listing instances.
type ListInstancesOptions struct {
	// Pagination
	Limit     int    // Page size (default: 50)
	PageToken string // Cursor token for pagination (format: "ISO_DATETIME||INSTANCE_ID")

	// Filters
	StatusFilter       WorkflowStatus // Filter by status
	WorkflowNameFilter string         // Filter by workflow name (partial match, case-insensitive)
	InstanceIDFilter   string         // Filter by instance ID (partial match, case-insensitive)
	StartedAfter       *time.Time     // Filter instances started after this time
	StartedBefore      *time.Time     // Filter instances started before this time
	InputFilters       map[string]any // Filter by JSON paths in input data (exact match)

	// Deprecated: Use StatusFilter instead
	Status WorkflowStatus
	// Deprecated: Use WorkflowNameFilter instead
	WorkflowName string
	// Deprecated: Use PageToken instead
	Offset int
}

// Fence identifies one execution lease.
type Fence struct {
	InstanceID, Owner string
	Epoch             int64
}

var ErrHistoryKeyConflict = errors.New("history key holds another command")
var ErrWorkflowAlreadyStarted = errors.New("workflow already started")

// HistoryBatchReader loads the immutable values referenced by replay pages.
type HistoryBatchReader interface {
	// HistoryBatch reads the requested distinct activity keys within one instance.
	// Order is immaterial. Completed values and reservation data are immutable.
	HistoryBatch(context.Context, string, []string) ([]*HistoryEvent, error)
	// HistoryReservations projects only identity and reservation metadata for
	// commands pending at capture time. Never read a later result into the batch.
	HistoryReservations(context.Context, string, []string) ([]*HistoryEvent, error)
}

// HistoryManager handles workflow execution history.
type HistoryManager interface {
	HistoryBatchReader
	// HistoryIndex returns commands (Seq > 0) in issue order in a single consistent read.
	HistoryIndex(context.Context, string) ([]HistoryEntry, error)

	// ReserveHistory inserts a command with an absent value (distinct from JSON null); matching repeats return the stored row.
	ReserveHistory(ctx context.Context, f *Fence, instanceID, key, cmd string, seq int64) (*HistoryEvent, error)
	// RecordHistory inserts a command and value. Matching repeats preserve the entire first row.
	RecordHistory(ctx context.Context, f *Fence, event *HistoryEvent) (*HistoryEvent, error)
	// SetHistoryValueIfNull only fills an existing reservation; the first value wins.
	SetHistoryValueIfNull(ctx context.Context, f *Fence, instanceID, key, cmd string, t HistoryEventType, data []byte) (*HistoryEvent, error)
	// GetHistoryEvent returns nil, nil when the key does not exist.
	GetHistoryEvent(ctx context.Context, instanceID, key string) (*HistoryEvent, error)

	// GetHistoryPaginated retrieves history events for an instance with pagination.
	// Returns events with id > afterID, up to limit events.
	// Returns (events, hasMore, error).
	GetHistoryPaginated(ctx context.Context, instanceID string, afterID int64, limit int) ([]*HistoryEvent, bool, error)

	// GetHistoryCount returns the total number of history events for an instance.
	GetHistoryCount(ctx context.Context, instanceID string) (int64, error)
}

// TimerSubscriptionManager handles timer subscriptions.
type TimerSubscriptionManager interface {
	// ReserveTimer atomically reserves a sleep and arms its timer with the first expiry.
	ReserveTimer(context.Context, *Fence, int64, *TimerSubscription) (*HistoryEvent, error)
	// FireTimer atomically records a timer result, wakes its instance, and removes the subscription.
	FireTimer(context.Context, *TimerSubscription) error

	// FindExpiredTimers finds timers that have expired.
	// limit specifies the maximum number of timers to return (0 = default 100).
	FindExpiredTimers(ctx context.Context, limit int) ([]*TimerSubscription, error)

	// RemoveTimerSubscription removes a timer subscription.
	RemoveTimerSubscription(ctx context.Context, instanceID, timerID string) error
}

// ========================================
// System Lock Manager
// ========================================

// SystemLockManager handles system-level locks for background tasks.
type SystemLockManager interface {
	// TryAcquireSystemLock attempts to acquire a system lock.
	// Returns true if the lock was acquired.
	TryAcquireSystemLock(ctx context.Context, lockName, workerID string, ttl time.Duration) (bool, error)

	// ReleaseSystemLock releases a system lock.
	ReleaseSystemLock(ctx context.Context, lockName, workerID string) error

	// CleanupExpiredSystemLocks removes expired system locks.
	CleanupExpiredSystemLocks(ctx context.Context) error
}

// Filters resolves legacy aliases when the corresponding current filter is empty.
func (o ListInstancesOptions) Filters() (name string, status WorkflowStatus) {
	return cmp.Or(o.WorkflowNameFilter, o.WorkflowName), cmp.Or(o.StatusFilter, o.Status)
}
