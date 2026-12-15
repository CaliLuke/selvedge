package replay

// Explicit denials complete queryStorage. Only foreign calls and query handlers return errors; coroutine stops do not return.

import (
	"context"
	"time"

	"github.com/CaliLuke/selvedge/backend"
)

func (s *queryStorage) NotifyRunnable(context.Context) {
	_ = s.stop()
}

func (s *queryStorage) Close() error {
	return s.stop()
}

func (s *queryStorage) CreateInstance(ctx context.Context, instance *backend.WorkflowInstance) error {
	return s.stop()
}

func (s *queryStorage) RequestCancel(ctx context.Context, instanceID, reason string) (backend.WorkflowStatus, error) {
	return "", s.stop()
}

func (s *queryStorage) CloseInstance(ctx context.Context, f backend.Fence, status backend.WorkflowStatus, output []byte, closeEvent *backend.HistoryEvent) error {
	return s.stop()
}

func (s *queryStorage) UpdateInstanceActivity(ctx context.Context, instanceID, activityID string) error {
	return s.stop()
}

func (s *queryStorage) ListInstances(ctx context.Context, opts backend.ListInstancesOptions) (*backend.PaginationResult, error) {
	return nil, s.stop()
}

func (s *queryStorage) AcquireLease(context.Context, string, string, time.Duration) (token backend.Fence, acquired bool, acquireErr error) {
	return backend.Fence{}, false, s.stop()
}

func (s *queryStorage) RenewLease(context.Context, backend.Fence, time.Duration) (bool, error) {
	return false, s.stop()
}

func (s *queryStorage) ReleaseLease(context.Context, backend.Fence, bool) error {
	return s.stop()
}

func (s *queryStorage) MarkRunnable(context.Context, string) error {
	return s.stop()
}

func (s *queryStorage) FindDispatchable(context.Context, int, ...string) ([]string, error) {
	return nil, s.stop()
}

func (s *queryStorage) RecordHistory(ctx context.Context, f *backend.Fence, event *backend.HistoryEvent) (*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) SetHistoryValueIfNull(ctx context.Context, f *backend.Fence, instanceID, key, cmd string, t backend.HistoryEventType, data []byte) (*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) GetHistoryCount(ctx context.Context, instanceID string) (int64, error) {
	return 0, s.stop()
}

func (s *queryStorage) ArrivedUndelivered(context.Context, string) (*backend.DeliveryBatch, error) {
	return nil, s.stop()
}

func (s *queryStorage) CommitObservation(context.Context, *backend.Fence, *backend.ObservationCommit) (*backend.ObservationResult, error) {
	return nil, s.stop()
}

func (s *queryStorage) CancelActivityAtYield(context.Context, *backend.Fence, string, string, string, []byte) (*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) ClaimActivityTasks(context.Context, string, time.Duration, int, backend.TaskFilter) ([]*backend.ActivityTask, error) {
	return nil, s.stop()
}

func (s *queryStorage) ClaimActivityTask(context.Context, string, string, string, time.Duration, []string) (*backend.ActivityTask, error) {
	return nil, s.stop()
}

func (s *queryStorage) RenewActivityTask(context.Context, backend.TaskClaim, time.Duration, bool) error {
	return s.stop()
}

func (s *queryStorage) CompleteActivityTask(context.Context, backend.TaskClaim, backend.HistoryEventType, []byte) error {
	return s.stop()
}

func (s *queryStorage) ReleaseActivityTask(context.Context, backend.TaskClaim) error {
	return s.stop()
}

func (s *queryStorage) StartChild(context.Context, *backend.Fence, int64, string, string, *backend.WorkflowInstance) (*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) CancelChild(context.Context, *backend.Fence, *backend.ChildCancel) (*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) ReadSnapshot(context.Context, string) (*backend.InstanceSnapshot, error) {
	return nil, s.stop()
}

func (s *queryStorage) FireTimer(context.Context, *backend.TimerSubscription) error {
	return s.stop()
}

func (s *queryStorage) FindExpiredTimers(ctx context.Context, limit int) ([]*backend.TimerSubscription, error) {
	return nil, s.stop()
}

func (s *queryStorage) RemoveTimerSubscription(ctx context.Context, instanceID, timerID string) error {
	return s.stop()
}

func (s *queryStorage) AppendSignal(ctx context.Context, instanceID, channel string, payload []byte) (int64, error) {
	return 0, s.stop()
}

func (s *queryStorage) NextSignal(ctx context.Context, instanceID, channel string) (*backend.Signal, error) {
	return nil, s.stop()
}

func (s *queryStorage) TryAcquireSystemLock(ctx context.Context, lockName, workerID string, ttl time.Duration) (bool, error) {
	return false, s.stop()
}

func (s *queryStorage) ReleaseSystemLock(ctx context.Context, lockName, workerID string) error {
	return s.stop()
}

func (s *queryStorage) CleanupExpiredSystemLocks(ctx context.Context) error {
	return s.stop()
}

func (s *queryStorage) RetryActivityTask(context.Context, backend.TaskClaim, []byte, time.Duration) error {
	return s.stop()
}
func (s *queryStorage) NextActivityDue(context.Context, backend.TaskFilter) (time.Duration, bool, error) {
	return 0, false, s.stop()
}
func (s *queryStorage) ListActivityTasks(context.Context, string) ([]*backend.ActivityTask, error) {
	return nil, s.stop()
}

func (s *queryStorage) FindActivityTimeouts(context.Context, int) ([]*backend.ActivityTimeout, error) {
	return nil, s.stop()
}
func (s *queryStorage) TimeoutActivityTask(context.Context, *backend.ActivityTimeout, []byte) error {
	return s.stop()
}

func (s *queryStorage) HistoryIndex(context.Context, string) ([]backend.HistoryEntry, error) {
	return nil, s.stop()
}
func (s *queryStorage) HistoryBatch(context.Context, string, []string) ([]*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) ReadSnapshotIndex(context.Context, string) (*backend.SnapshotIndex, error) {
	return nil, s.stop()
}

func (s *queryStorage) HistoryReservations(context.Context, string, []string) ([]*backend.HistoryEvent, error) {
	return nil, s.stop()
}

func (s *queryStorage) OpenReplay(context.Context, string) (*backend.ReplayHead, error) {
	return nil, s.stop()
}
func (s *queryStorage) ReplayPage(context.Context, backend.ReplayPoint, backend.HistoryCursor) ([]backend.HistoryEntry, error) {
	return nil, s.stop()
}
func (s *queryStorage) ReplayKey(context.Context, backend.ReplayPoint, string) (*backend.HistoryEntry, error) {
	return nil, s.stop()
}
func (s *queryStorage) ReplaySignals(context.Context, backend.ReplayPoint, int64) ([]backend.SignalPosition, error) {
	return nil, s.stop()
}
func (s *queryStorage) ReplaySignalStats(context.Context, backend.ReplayPoint, string, int64) (backend.SignalStats, error) {
	return backend.SignalStats{}, s.stop()
}
