package replay

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/hooks"
)

type brokenBatch struct {
	backend.Store
	calls   int
	failure error
}

func (s *brokenBatch) HistoryBatch(context.Context, string, []string) ([]*backend.HistoryEvent, error) {
	s.calls++
	return nil, s.failure
}

func TestHistoryReadFailureRetriesAttempt(t *testing.T) {
	ctx := t.Context()
	s := &brokenBatch{Store: setupTestStorage(t), failure: errors.New("read failed")}
	require.NoError(t, s.CreateInstance(ctx, &backend.WorkflowInstance{InstanceID: "batch", WorkflowName: "test", Status: backend.StatusRunning, StartedAt: time.Now()}))
	f, ok, err := s.AcquireLease(ctx, "batch", "seed", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	_, err = s.RecordHistory(ctx, &f, &backend.HistoryEvent{InstanceID: "batch", Seq: 1, Command: "step", ActivityID: "step", EventData: []byte("null"), EventType: backend.HistoryActivityCompleted, DataType: "json"})
	require.NoError(t, err)
	require.NoError(t, s.ReleaseLease(ctx, f, true))
	e := NewEngine(s, &hooks.NoOpHooks{}, "worker", testErrorCodec{})
	err = e.Run(ctx, "batch", func(ec *ExecutionContext) (any, error) {
		_, _ = ec.Issue("step", "step")
		return "caught", nil
	})
	require.ErrorIs(t, err, s.failure)
	require.Equal(t, 1, s.calls)
	inst, err := s.GetInstance(ctx, "batch")
	require.NoError(t, err)
	require.Equal(t, backend.StatusRunning, inst.Status)
	require.True(t, inst.Runnable)
	err = e.Run(ctx, "batch", func(ec *ExecutionContext) (any, error) {
		_, err := ec.Issue("changed", "step")
		return nil, err
	})
	var divergence *NondeterminismError
	require.ErrorAs(t, err, &divergence)
	require.Equal(t, 1, s.calls)
}

func TestHistoryWindowEvictsConsumedPayloads(t *testing.T) {
	rows := make(map[string]*backend.HistoryEvent)
	index := make([]backend.HistoryEntry, 0, 35)
	for i := range 35 {
		key := string(rune('a' + i))
		size := 1
		if i == 33 {
			size = historyBatchBytes + 1
		}
		h := &backend.HistoryEvent{InstanceID: "test", ActivityID: key, ID: int64(i + 1), Seq: int64(i + 1), EventData: make([]byte, size)}
		rows[key] = h
		index = append(index, h.Entry())
	}
	w := NewHistoryWindow(index)
	s := &historyRows{rows: rows}
	for i, h := range index {
		row, err := w.Next(t.Context(), s, "test")
		require.NoError(t, err)
		require.Same(t, rows[h.ActivityID], row)
		require.NotContains(t, w.rows, h.ActivityID)
		if i == 0 {
			require.Len(t, w.rows, 31)
		}
		if i >= 32 {
			require.Empty(t, w.rows)
		}
	}
	require.Equal(t, []int{32, 1, 1, 1}, s.sizes)
	row, err := w.Next(t.Context(), s, "test")
	require.NoError(t, err)
	require.Nil(t, row)
	delete(rows, index[0].ActivityID)
	_, err = NewHistoryWindow(index).Next(t.Context(), s, "test")
	require.Error(t, err)
}

type historyRows struct {
	backend.HistoryManager
	rows  map[string]*backend.HistoryEvent
	sizes []int
}

func (s *historyRows) HistoryBatch(_ context.Context, _ string, keys []string) ([]*backend.HistoryEvent, error) {
	s.sizes = append(s.sizes, len(keys))
	out := make([]*backend.HistoryEvent, 0, len(keys))
	for _, key := range keys {
		out = append(out, s.rows[key])
	}
	return out, nil
}

func (s *historyRows) HistoryReservations(_ context.Context, _ string, keys []string) ([]*backend.HistoryEvent, error) {
	out := make([]*backend.HistoryEvent, 0, len(keys))
	for _, k := range keys {
		row := *s.rows[k]
		row.EventData = nil
		row.EventDataBinary = nil
		out = append(out, &row)
	}
	return out, nil
}

func TestWindowDoesNotPrefetchConcurrentCompletions(t *testing.T) {
	first := &backend.HistoryEvent{InstanceID: "id", ActivityID: "a", Seq: 1, EventData: []byte("true")}
	empty := &backend.HistoryEvent{InstanceID: "id", ActivityID: "b", Seq: 2, EventType: backend.HistoryReserved}
	timer := &backend.HistoryEvent{InstanceID: "id", ActivityID: "c", Seq: 3, EventType: backend.HistoryReserved, ReservationData: []byte("{}")}
	index := []backend.HistoryEntry{first.Entry(), empty.Entry(), timer.Entry()}
	s := &historyRows{rows: map[string]*backend.HistoryEvent{"a": first, "b": empty, "c": timer}}
	empty.EventData = make([]byte, historyBatchBytes*2)
	timer.EventData = []byte("null")
	timer.EventType = backend.HistoryTimerExpired
	timer.DeliveredSeq = 4
	w := NewHistoryWindow(index)
	for i, h := range index {
		row, err := w.Next(t.Context(), s, "id")
		require.NoError(t, err)
		require.Equal(t, h, row.Entry())
		if i < 2 {
			require.Equal(t, []int{1}, s.sizes)
		}
	}
	require.Equal(t, []int{1}, s.sizes)
}
