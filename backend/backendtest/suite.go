// Package backendtest exercises the persistence contract without database-specific APIs.
package backendtest

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	b "github.com/CaliLuke/selvedge/backend"
)

// Run exercises an isolated, initially empty database. Reopening must return
// the same durable data. No worker or timer poller should be running.
func Run(t *testing.T, open b.Open) {
	ctx := t.Context()
	s, err := open(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		if s != nil {
			require.NoError(t, s.Close())
		}
	})
	t.Run("lease_takeover", func(t *testing.T) { takeover(t, s) })
	t.Run("observation_rollback", func(t *testing.T) { observation(t, s) })
	t.Run("attempt_fencing", func(t *testing.T) { attempts(t, s) })
	t.Run("child_completion", func(t *testing.T) { child(t, s) })
	t.Run("timers", func(t *testing.T) { timers(t, s) })
	t.Run("leader", func(t *testing.T) { leader(t, s) })
	t.Run("expiry", func(t *testing.T) { expiry(t, s) })
	t.Run("snapshot_pages", func(t *testing.T) { snapshotPages(t, s) })
	t.Run("signal_pages", func(t *testing.T) { signalPages(t, s) })
	t.Run("stream_snapshot", func(t *testing.T) { streamSnapshot(t, s) })
	t.Run("indexed_history", func(t *testing.T) { indexedHistory(t, s) })
	t.Run("pagination", func(t *testing.T) { pagination(t, s) })
	t.Run("cancellation", func(t *testing.T) { cancellation(t, s) })
	t.Run("deadlines", func(t *testing.T) { deadlines(t, s) })
	t.Run("scope", func(t *testing.T) { scope(t, s) })
	t.Run("reopen", func(t *testing.T) {
		f := create(t, s, "restart")
		_, err := s.RecordHistory(ctx, &f, &b.HistoryEvent{InstanceID: f.InstanceID, ActivityID: "time", Seq: 1, Command: "now", EventType: b.HistoryNowRecorded, EventData: []byte("null"), DataType: "json"})
		require.NoError(t, err)
		_, err = s.ReserveHistory(ctx, &f, f.InstanceID, "pending", "sleep", 2)
		require.NoError(t, err)
		_, err = s.AppendSignal(ctx, f.InstanceID, "in", []byte("7"))
		require.NoError(t, err)
		require.NoError(t, s.ReleaseLease(ctx, f, false))
		require.NoError(t, s.Close())
		s, err = open(ctx)
		require.NoError(t, err)
		snap, err := s.ReadSnapshot(ctx, f.InstanceID)
		require.NoError(t, err)
		require.NotNil(t, snap)
		require.True(t, snap.Instance.Runnable)
		require.Len(t, snap.History, 2)
		require.JSONEq(t, "null", string(snap.History[0].EventData))
		require.Nil(t, snap.History[1].EventData)
		sig, err := s.NextSignal(ctx, f.InstanceID, "in")
		require.NoError(t, err)
		require.NotNil(t, sig)
		require.Equal(t, "7", string(sig.Payload))
	})
}

func instance(id string) *b.WorkflowInstance {
	now := time.Now().UTC()
	return &b.WorkflowInstance{InstanceID: id, WorkflowName: "conformance", Status: b.StatusRunning, InputData: []byte(`{"item":{"n":123}}`), StartedAt: now, UpdatedAt: now}
}
func create(t *testing.T, s b.Store, id string) b.Fence {
	t.Helper()
	require.NoError(t, s.CreateInstance(t.Context(), instance(id)))
	return acquire(t, s, id)
}
func acquire(t *testing.T, s b.Store, id string) b.Fence {
	t.Helper()
	f, ok, err := s.AcquireLease(t.Context(), id, "worker", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	return f
}

func takeover(t *testing.T, s b.Store) {
	ctx := t.Context()
	require.NoError(t, s.CreateInstance(ctx, instance("race")))
	require.ErrorIs(t, s.CreateInstance(ctx, instance("race")), b.ErrWorkflowAlreadyStarted)
	var wg sync.WaitGroup
	type result struct {
		f   b.Fence
		ok  bool
		err error
	}
	var results [2]result
	for i := range results {
		wg.Go(func() { r := &results[i]; r.f, r.ok, r.err = s.AcquireLease(ctx, "race", "same-process", time.Minute) })
	}
	wg.Wait()
	require.NoError(t, results[0].err)
	require.NoError(t, results[1].err)
	require.NotEqual(t, results[0].ok, results[1].ok)
	old := results[0].f
	if !results[0].ok {
		old = results[1].f
	}
	require.NoError(t, s.ReleaseLease(ctx, old, true))
	fresh := acquire(t, s, "race")
	require.Greater(t, fresh.Epoch, old.Epoch)
	_, err := s.ReserveHistory(ctx, &old, "race", "k", "sleep", 1)
	require.ErrorIs(t, err, b.ErrFenced)
	require.ErrorIs(t, s.CloseInstance(ctx, old, b.StatusCompleted, nil, nil), b.ErrFenced)
	count, err := s.GetHistoryCount(ctx, "race")
	require.NoError(t, err)
	require.Zero(t, count)
	_, err = s.ReserveHistory(ctx, &fresh, "race", "k", "sleep", 1)
	require.NoError(t, err)
	_, err = s.ReserveHistory(ctx, &fresh, "race", "k", "other", 1)
	require.ErrorIs(t, err, b.ErrHistoryKeyConflict)
	for _, value := range []string{"1", "2"} {
		h, err := s.SetHistoryValueIfNull(ctx, &fresh, "race", "k", "sleep", b.HistoryTimerExpired, []byte(value))
		require.NoError(t, err)
		require.Equal(t, "1", string(h.EventData))
	}
}

func observation(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := create(t, s, "inbox")
	id, err := s.AppendSignal(ctx, "inbox", "c", []byte("42"))
	require.NoError(t, err)
	c := &b.ObservationCommit{Seq: 1, DeliverAll: true, Record: &b.HistoryEvent{InstanceID: "inbox", ActivityID: "r", Command: "receive:c", Seq: 1, EventType: b.HistorySignalReceived, DataType: "json"}, Consume: &b.SignalConsume{ID: id + 1, Channel: "c"}}
	_, err = s.CommitObservation(ctx, &f, c)
	require.ErrorIs(t, err, b.ErrSignalNotAvailable)
	snap, err := s.ReadSnapshot(ctx, "inbox")
	require.NoError(t, err)
	require.Empty(t, snap.History)
	require.Empty(t, snap.Signals)
	c.Consume.ID = id
	for range 2 {
		r, err := s.CommitObservation(ctx, &f, c)
		require.NoError(t, err)
		require.Equal(t, "42", string(r.Stored.EventData))
		require.Len(t, r.Delivered.Signals, 1)
	}
	sig, err := s.NextSignal(ctx, "inbox", "c")
	require.NoError(t, err)
	require.Nil(t, sig)
	snap, err = s.ReadSnapshot(ctx, "inbox")
	require.NoError(t, err)
	require.Len(t, snap.Signals, 1)
	require.Equal(t, int64(1), snap.Signals[0].ConsumedSeq)
	require.NoError(t, s.CloseInstance(ctx, f, b.StatusCompleted, []byte("1"), nil))
	_, err = s.AppendSignal(ctx, "inbox", "c", []byte("1"))
	require.ErrorIs(t, err, b.ErrWorkflowAlreadyCompleted)
}

func attempts(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := create(t, s, "tasks")
	_, err := s.ReserveActivity(ctx, &f, 1, "a", "activity:work", &b.ActivityTask{InstanceID: "tasks", ActivityName: "work", Queue: "q", InputData: []byte("1"), MaxAttempts: 3})
	require.NoError(t, err)
	filter := b.TaskFilter{Names: []string{"work"}, Queues: []string{}}
	tasks, err := s.ClaimActivityTasks(ctx, "w", time.Minute, 1, filter)
	require.NoError(t, err)
	require.Empty(t, tasks)
	filter.Queues = nil
	tasks, err = s.ClaimActivityTasks(ctx, "w", time.Minute, 1, filter)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	old := tasks[0].Claim()
	require.NoError(t, s.RetryActivityTask(ctx, old, []byte("1"), 0))
	task, err := s.ClaimActivityTask(ctx, "tasks", "a", "w", time.Minute, nil)
	require.NoError(t, err)
	require.NotNil(t, task)
	require.Equal(t, 1, task.Failures)
	require.Greater(t, task.ClaimEpoch, old.Epoch)
	require.ErrorIs(t, s.CompleteActivityTask(ctx, old, b.HistoryActivityCompleted, []byte("0")), b.ErrFenced)
	require.NoError(t, s.CompleteActivityTask(ctx, task.Claim(), b.HistoryActivityCompleted, []byte("2")))
	h, err := s.GetHistoryEvent(ctx, "tasks", "a")
	require.NoError(t, err)
	require.Equal(t, "2", string(h.EventData))
}

func child(t *testing.T, s b.Store) {
	ctx := t.Context()
	p := create(t, s, "parent")
	_, err := s.StartChild(ctx, &p, 1, "ch", "child:conformance", instance("child"))
	require.NoError(t, err)
	require.NoError(t, s.ReleaseLease(ctx, p, false))
	f := acquire(t, s, "child")
	require.NoError(t, s.CloseInstance(ctx, f, b.StatusCompleted, []byte("3"), nil))
	snap, err := s.ReadSnapshot(ctx, "parent")
	require.NoError(t, err)
	require.True(t, snap.Instance.Runnable)
	require.Len(t, snap.History, 1)
	require.Equal(t, b.HistoryChildCompleted, snap.History[0].EventType)
	require.Equal(t, "3", string(snap.History[0].EventData))
}

func timers(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := create(t, s, "timer")
	timer := &b.TimerSubscription{InstanceID: "timer", TimerID: "sleep", ActivityID: "sleep", ExpiresAt: time.Now().Add(-time.Hour)}
	_, err := s.ReserveTimer(ctx, &f, 1, timer)
	require.NoError(t, err)
	require.NoError(t, s.ReleaseLease(ctx, f, false))
	due, err := s.FindExpiredTimers(ctx, 10)
	require.NoError(t, err)
	require.Len(t, due, 1)
	require.NoError(t, s.FireTimer(ctx, due[0]))
	f = acquire(t, s, "timer")
	require.NoError(t, s.FireTimer(ctx, due[0]))
	require.NoError(t, s.ReleaseLease(ctx, f, false))
	snap, err := s.ReadSnapshot(ctx, "timer")
	require.NoError(t, err)
	require.False(t, snap.Instance.Runnable)
	require.Len(t, snap.History, 1)
	require.Equal(t, b.HistoryTimerExpired, snap.History[0].EventType)
}
func leader(t *testing.T, s b.Store) {
	require.NoError(t, s.CleanupExpiredSystemLocks(t.Context()))
	ctx := t.Context()
	ok, err := s.TryAcquireSystemLock(ctx, "leader", "one", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = s.TryAcquireSystemLock(ctx, "leader", "two", time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, s.ReleaseSystemLock(ctx, "leader", "one"))
	ok, err = s.TryAcquireSystemLock(ctx, "leader", "two", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
}
