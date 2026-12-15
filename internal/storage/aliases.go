package storage

import "github.com/CaliLuke/selvedge/backend"

type Store = backend.Store
type WorkflowStatus = backend.WorkflowStatus
type WorkflowInstance = backend.WorkflowInstance
type HistoryEventType = backend.HistoryEventType
type HistoryEvent = backend.HistoryEvent
type TimerSubscription = backend.TimerSubscription
type PaginationResult = backend.PaginationResult
type SystemLock = backend.SystemLock

const StatusRunning = backend.StatusRunning
const StatusCompleted = backend.StatusCompleted
const StatusFailed = backend.StatusFailed
const StatusCancelled = backend.StatusCancelled
const HistoryScopeCancelled = backend.HistoryScopeCancelled
const HistoryReserved = backend.HistoryReserved
const HistoryActivityCancelled = backend.HistoryActivityCancelled
const HistoryActivityCompleted = backend.HistoryActivityCompleted
const HistoryActivityFailed = backend.HistoryActivityFailed
const HistoryTimerExpired = backend.HistoryTimerExpired
const HistoryTimerCancelled = backend.HistoryTimerCancelled
const HistoryTimerSuperseded = backend.HistoryTimerSuperseded
const HistorySignalReceived = backend.HistorySignalReceived
const HistorySignalCancelled = backend.HistorySignalCancelled
const HistoryAwaitCompleted = backend.HistoryAwaitCompleted
const HistoryAwaitCancelled = backend.HistoryAwaitCancelled
const HistorySignalNone = backend.HistorySignalNone
const HistorySignalTimeout = backend.HistorySignalTimeout
const HistoryWorkflowFailed = backend.HistoryWorkflowFailed
const HistoryWorkflowCancelled = backend.HistoryWorkflowCancelled
const HistoryNowRecorded = backend.HistoryNowRecorded

type ActivityTask = backend.ActivityTask
type ActivityTimeout = backend.ActivityTimeout
type TaskFilter = backend.TaskFilter
type TaskClaim = backend.TaskClaim
type ActivityTaskManager = backend.ActivityTaskManager
type LeaseManager = backend.LeaseManager

var ErrFenced = backend.ErrFenced

type InstanceClosedError = backend.InstanceClosedError
type Signal = backend.Signal
type SignalManager = backend.SignalManager

var ErrInvalidSignalChannel = backend.ErrInvalidSignalChannel
var ErrSignalNotAvailable = backend.ErrSignalNotAvailable
var ErrWorkflowAlreadyCompleted = backend.ErrWorkflowAlreadyCompleted
var ErrWorkflowAlreadyFailed = backend.ErrWorkflowAlreadyFailed
var ErrWorkflowAlreadyCancelled = backend.ErrWorkflowAlreadyCancelled

type ChildReservation = backend.ChildReservation
type ChildCancel = backend.ChildCancel
type ChildManager = backend.ChildManager

const HistoryChildCompleted = backend.HistoryChildCompleted
const HistoryChildFailed = backend.HistoryChildFailed
const HistoryChildCancelled = backend.HistoryChildCancelled
const HistoryChildStartFailed = backend.HistoryChildStartFailed

type SleepReservation = backend.SleepReservation
type InstanceSnapshot = backend.InstanceSnapshot
type SnapshotReader = backend.SnapshotReader
type SignalRef = backend.SignalRef
type SignalPosition = backend.SignalPosition
type DeliveryBatch = backend.DeliveryBatch
type HistoryFill = backend.HistoryFill
type SignalConsume = backend.SignalConsume
type TimerRetire = backend.TimerRetire
type ObservationCommit = backend.ObservationCommit
type ObservationResult = backend.ObservationResult
type DeliveryManager = backend.DeliveryManager

var ErrDeliveryConflict = backend.ErrDeliveryConflict

type ScopeTarget = backend.ScopeTarget
type ScopeCancel = backend.ScopeCancel

var ErrInstanceNotFound = backend.ErrInstanceNotFound
var ErrInstanceClosed = backend.ErrInstanceClosed

type InstanceManager = backend.InstanceManager
type ListInstancesOptions = backend.ListInstancesOptions
type Fence = backend.Fence
type HistoryManager = backend.HistoryManager
type TimerSubscriptionManager = backend.TimerSubscriptionManager
type SystemLockManager = backend.SystemLockManager

var ErrHistoryKeyConflict = backend.ErrHistoryKeyConflict
var ErrWorkflowAlreadyStarted = backend.ErrWorkflowAlreadyStarted
