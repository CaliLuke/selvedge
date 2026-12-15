package backendtest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	b "github.com/CaliLuke/selvedge/backend"
)

func expiry(t *testing.T, s b.Store) {
	ctx := t.Context()
	require.NoError(t, s.CreateInstance(ctx, instance("expired")))
	old, ok, err := s.AcquireLease(ctx, "expired", "w", time.Millisecond)
	require.NoError(t, err)
	require.True(t, ok)
	var f b.Fence
	require.Eventually(t, func() bool {
		f, ok, err = s.AcquireLease(ctx, "expired", "w", time.Minute)
		return err == nil && ok
	}, 3*time.Second, 5*time.Millisecond)
	require.Greater(t, f.Epoch, old.Epoch)
	ok, err = s.RenewLease(ctx, old, time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = s.RenewLease(ctx, f, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	rejected := false
	stale := b.ContextWithFenceRejection(b.ContextWithFence(ctx, old), func(error) { rejected = true })
	require.ErrorIs(t, s.UpdateInstanceActivity(stale, "expired", "obsolete"), b.ErrFenced)
	require.True(t, rejected)
	require.NoError(t, s.UpdateInstanceActivity(b.ContextWithFence(ctx, f), "expired", "next"))
	i, err := s.GetInstance(ctx, "expired")
	require.NoError(t, err)
	require.Equal(t, "next", i.CurrentActivityID)
	require.NoError(t, s.MarkRunnable(ctx, "expired"))
	require.NoError(t, s.ReleaseLease(ctx, f, false))
	ids, err := s.FindDispatchable(ctx, 100, []string{}...)
	require.NoError(t, err)
	require.Empty(t, ids)
	ids, err = s.FindDispatchable(ctx, 100, "conformance")
	require.NoError(t, err)
	require.Contains(t, ids, "expired")
}

func pagination(t *testing.T, s b.Store) {
	ctx := t.Context()
	for _, id := range []string{"page1", "page2"} {
		i := instance(id)
		i.StartedAt = time.Date(2024, 2, 3, 4, 5, 6, 0, time.UTC)
		require.NoError(t, s.CreateInstance(ctx, i))
	}
	opts := b.ListInstancesOptions{Limit: 1, WorkflowNameFilter: "FoRm", InstanceIDFilter: "PAGE", InputFilters: map[string]any{"item.n": 123}}
	for _, id := range []string{"page2", "page1"} {
		p, err := s.ListInstances(ctx, opts)
		require.NoError(t, err)
		require.Len(t, p.Instances, 1)
		require.Equal(t, id, p.Instances[0].InstanceID)
		require.Equal(t, id == "page2", p.HasMore)
		opts.PageToken = p.NextPageToken
	}
	opts.InputFilters = map[string]any{"item..n": 1}
	_, err := s.ListInstances(ctx, opts)
	require.Error(t, err)
}

func cancellation(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := create(t, s, "cancel")
	_, err := s.StartChild(ctx, &f, 1, "child", "child:conformance", instance("target"))
	require.NoError(t, err)
	_, err = s.CancelChild(ctx, &f, &b.ChildCancel{ChildKey: "child", ChildID: "target", ChildCommand: "child:conformance", EventData: []byte("true")})
	require.NoError(t, err)
	requested, err := s.IsCancelRequested(ctx, "target")
	require.NoError(t, err)
	require.True(t, requested)
	for _, reason := range []string{"first", "second"} {
		status, err := s.RequestCancel(ctx, "cancel", reason)
		require.NoError(t, err)
		require.Equal(t, b.StatusRunning, status)
	}
	snap, err := s.ReadSnapshot(ctx, "cancel")
	require.NoError(t, err)
	require.True(t, snap.CancelRequested)
	require.Equal(t, "first", snap.Instance.CancelReason)
	_, err = s.ReserveTimer(ctx, &f, 2, &b.TimerSubscription{InstanceID: "cancel", TimerID: "remove", ActivityID: "remove", ExpiresAt: time.Now().Add(-time.Hour)})
	require.NoError(t, err)
	require.NoError(t, s.RemoveTimerSubscription(b.ContextWithFence(ctx, f), "cancel", "remove"))
	_, err = s.ReserveActivity(ctx, &f, 3, "a", "activity:job", &b.ActivityTask{InstanceID: "cancel", ActivityName: "job", InputData: []byte("{}")})
	require.NoError(t, err)
	h, err := s.CancelActivityAtYield(ctx, &f, "cancel", "a", "activity:job", []byte("true"))
	require.NoError(t, err)
	require.Equal(t, b.HistoryActivityCancelled, h.EventType)
	tasks, err := s.ListActivityTasks(ctx, "cancel")
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, "cancelled", tasks[0].Status)
}

func deadlines(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := create(t, s, "timeout")
	_, err := s.ReserveActivity(ctx, &f, 1, "a", "activity:deadline", &b.ActivityTask{InstanceID: "timeout", ActivityName: "deadline", InputData: []byte("1"), MaxAttempts: 1})
	require.NoError(t, err)
	_, found, err := s.NextActivityDue(ctx, b.TaskFilter{Names: []string{"deadline"}})
	require.NoError(t, err)
	require.True(t, found)
	v, err := s.ClaimActivityTask(ctx, "timeout", "a", "w", time.Minute, nil)
	require.NoError(t, err)
	require.NotNil(t, v)
	require.NoError(t, s.RenewActivityTask(ctx, v.Claim(), time.Minute, true))
	require.NoError(t, s.ReleaseActivityTask(ctx, v.Claim()))
	v, err = s.ClaimActivityTask(ctx, "timeout", "a", "w", time.Millisecond, nil)
	require.NoError(t, err)
	require.NotNil(t, v)
	var due []*b.ActivityTimeout
	require.Eventually(t, func() bool {
		due, err = s.FindActivityTimeouts(ctx, 10)
		return err == nil && len(due) == 1
	}, 3*time.Second, 5*time.Millisecond)
	require.True(t, due[0].Exhausted)
	require.ErrorIs(t, s.CompleteActivityTask(ctx, v.Claim(), b.HistoryActivityCompleted, []byte("2")), b.ErrFenced)
	require.NoError(t, s.TimeoutActivityTask(ctx, due[0], []byte("3")))
	require.ErrorIs(t, s.TimeoutActivityTask(ctx, due[0], []byte("4")), b.ErrFenced)
	pending, err := s.ArrivedUndelivered(ctx, "timeout")
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, pending.HistoryKeys)
}

func scope(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := create(t, s, "scope")
	_, err := s.ReserveTimer(ctx, &f, 1, &b.TimerSubscription{InstanceID: "scope", TimerID: "t", ActivityID: "t", ExpiresAt: time.Now().Add(-time.Hour)})
	require.NoError(t, err)
	_, err = s.StartChild(ctx, &f, 2, "c", "child:conformance", instance("scoped"))
	require.NoError(t, err)
	_, err = s.ReserveActivity(ctx, &f, 3, "a", "activity:job", &b.ActivityTask{InstanceID: "scope", ActivityName: "job", InputData: []byte("1")})
	require.NoError(t, err)
	c := &b.ObservationCommit{Seq: 4, DeliverAll: true, Record: &b.HistoryEvent{InstanceID: "scope", ActivityID: "stop", Seq: 4, Command: "scope_cancel", EventType: b.HistoryScopeCancelled, EventData: []byte("true"), DataType: "json"}, Cancel: &b.ScopeCancel{Targets: []b.ScopeTarget{
		{Key: "t", Command: "sleep", Kind: "timer"}, {Key: "c", Command: "child:conformance", Kind: "child"}, {Key: "a", Command: "activity:job", Kind: "activity"},
	}}}
	_, err = s.CommitObservation(ctx, &f, c)
	require.NoError(t, err)
	due, err := s.FindExpiredTimers(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, due)
	cancelled, err := s.IsCancelRequested(ctx, "scoped")
	require.NoError(t, err)
	require.True(t, cancelled)
	page, more, err := s.GetHistoryPaginated(ctx, "scope", 0, 2)
	require.NoError(t, err)
	require.True(t, more)
	require.Len(t, page, 2)
	require.Equal(t, b.HistoryTimerCancelled, page[0].EventType)
	require.Equal(t, b.HistoryChildCancelled, page[1].EventType)
	last, more, err := s.GetHistoryPaginated(ctx, "scope", page[1].ID, 2)
	require.NoError(t, err)
	require.False(t, more)
	require.Len(t, last, 2)
	require.Equal(t, b.HistoryActivityCancelled, last[0].EventType)
	for _, h := range append(page, last...) {
		require.Equal(t, int64(4), h.DeliveredSeq)
	}
}
