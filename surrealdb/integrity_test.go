package surrealdb

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	b "github.com/CaliLuke/selvedge/backend"
)

func TestInvalidDocuments(t *testing.T) {
	for _, payload := range []string{`not json`, `{"Version":2,"Meta":{"Locks":{}}}`, `{"Version":1,"Meta":{}}`, `{"Version":1,"Workflow":{"Tasks":{},"Timers":{},"History":[null]}}`} {
		db := database{}
		require.Error(t, db.begin().importDocument(payload))
	}
}

func TestDetachedResultsAndConflicts(t *testing.T) {
	ctx := t.Context()
	open := New(t.TempDir())
	s, err := open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	input := []byte(`{"x":1}`)
	require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: "x", WorkflowName: "job", Status: b.StatusRunning, InputData: input}))
	input[0] = '!'
	f, ok, err := s.AcquireLease(ctx, "x", "owner", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	event := &b.HistoryEvent{Seq: 1, InstanceID: "x", ActivityID: "a", Command: "now", EventType: b.HistoryNowRecorded, EventData: []byte("1")}
	row, err := s.RecordHistory(ctx, &f, event)
	require.NoError(t, err)
	row.EventData[0] = '2'
	snap, err := s.ReadSnapshot(ctx, "x")
	require.NoError(t, err)
	require.Equal(t, `{"x":1}`, string(snap.Instance.InputData))
	require.Equal(t, "1", string(snap.History[0].EventData))
	snap.History[0].EventData[0] = '3'
	_, err = s.ReserveHistory(ctx, &f, "x", "b", "sleep", 1)
	require.ErrorIs(t, err, b.ErrHistoryKeyConflict)
	row, err = s.GetHistoryEvent(ctx, "x", "a")
	require.NoError(t, err)
	require.Equal(t, "1", string(row.EventData))
	page, err := s.ListInstances(ctx, b.ListInstancesOptions{InputFilters: map[string]any{"x": 1}})
	require.NoError(t, err)
	require.Len(t, page.Instances, 1)
	require.Nil(t, page.Instances[0].InputData)
}

func TestLegacyMigration(t *testing.T) {
	path := t.TempDir()
	ctx := t.Context()
	var e engine
	require.NoError(t, e.open(path))
	now := time.Now().UTC()
	v := &legacyDocument{
		Instance: b.WorkflowInstance{InstanceID: "old", WorkflowName: "job", Status: b.StatusRunning, StartedAt: now, Runnable: true},
		History:  []*b.HistoryEvent{{InstanceID: "old", ID: 1, ActivityID: "first", Seq: 1, Command: "step", EventType: b.HistoryActivityCompleted, EventData: []byte("null")}},
		Timers:   map[string]*b.TimerSubscription{"sleep": {ID: 2, InstanceID: "old", TimerID: "sleep", ExpiresAt: now}},
		Tasks:    map[string]*b.ActivityTask{"job": {ID: 3, InstanceID: "old", ActivityID: "job", Status: "queued", ActivityName: "work"}},
		Signals:  []*b.Signal{{ID: 4, InstanceID: "old", Channel: "in", Payload: []byte("5")}},
	}
	meta := &metadata{Next: 4, Locks: map[string]b.SystemLock{"leader": {LockName: "leader", LockedBy: "worker", ExpiresAt: now.Add(time.Hour)}}}
	for key, val := range map[string]envelope{"meta": {Version: 1, Meta: meta}, "w_b2xk": {Version: 1, Workflow: v}} {
		data, err := json.Marshal(val)
		require.NoError(t, err)
		_, err = e.query("CREATE type::record('sv_document',$args[0]) SET payload=$args[1]", []string{key, string(data)}, false)
		require.NoError(t, err)
	}
	require.NoError(t, e.close())
	open := New(path)
	s, err := open(ctx)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	s, err = open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	rows, err := s.HistoryIndex(ctx, "old")
	require.NoError(t, err)
	require.Equal(t, []b.HistoryEntry{v.History[0].Entry()}, rows)
	timers, err := s.FindExpiredTimers(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, v.Timers["sleep"], timers[0])
	tasks, err := s.ListActivityTasks(ctx, "old")
	require.NoError(t, err)
	require.Equal(t, v.Tasks["job"], tasks[0])
	signal, err := s.NextSignal(ctx, "old", "in")
	require.NoError(t, err)
	require.Equal(t, v.Signals[0], signal)
	id, err := s.AppendSignal(ctx, "old", "other", nil)
	require.NoError(t, err)
	require.Equal(t, int64(5), id)
	ok, err := s.TryAcquireSystemLock(ctx, "leader", "other", time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestPayloadIsolationAcrossReopen(t *testing.T) {
	ctx := t.Context()
	open := New(t.TempDir())
	s, err := open(ctx)
	require.NoError(t, err)
	const id = "test:';$args[0]"
	require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: id, WorkflowName: "wf", Status: b.StatusRunning}))
	f, ok, err := s.AcquireLease(ctx, id, "worker", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	for i, key := range []string{"first", "corrupt"} {
		_, err = s.RecordHistory(ctx, &f, &b.HistoryEvent{InstanceID: id, ActivityID: key, Command: "step", Seq: int64(i + 1), EventType: b.HistoryActivityCompleted, EventData: []byte("true")})
		require.NoError(t, err)
	}
	_, err = s.(*store).engine.query("UPDATE type::record('sv_value',$args[0]) SET payload='invalid'", []string{pair(id, "corrupt")}, false)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	s, err = open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	index, err := s.HistoryIndex(ctx, id)
	require.NoError(t, err)
	require.Len(t, index, 2)
	rows, err := s.HistoryBatch(ctx, id, []string{"first"})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "true", string(rows[0].EventData))
	_, err = s.ReserveHistory(ctx, &f, id, "third", "sleep", 3)
	require.NoError(t, err)
	count, err := s.GetHistoryCount(ctx, id)
	require.NoError(t, err)
	require.Equal(t, int64(3), count)
	_, err = s.GetHistoryEvent(ctx, id, "corrupt")
	require.Error(t, err)
	_, err = s.ReadSnapshot(ctx, id)
	require.Error(t, err)
}

func TestUpgradeHistoryIndex(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	open := New(path)
	s, err := open(ctx)
	require.NoError(t, err)
	require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: "old-index", WorkflowName: "job", Status: b.StatusRunning}))
	f, ok, err := s.AcquireLease(ctx, "old-index", "owner", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	row, err := s.ReserveTimer(ctx, &f, 1, &b.TimerSubscription{InstanceID: f.InstanceID, TimerID: "key", ActivityID: "key", ExpiresAt: time.Now().Add(time.Hour)})
	require.NoError(t, err)
	key := pair(f.InstanceID, row.ActivityID)
	_, err = s.(*store).engine.query(`DELETE sv_counter:index_schema;
 DELETE type::record('sv_reservation',$args[0]);
 UPDATE type::record('sv_history',$args[0]) SET revision=NONE,payload='{}';`, []string{key}, false)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	s, err = open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	index, err := s.ReadSnapshotIndex(ctx, f.InstanceID)
	require.NoError(t, err)
	require.Equal(t, []b.HistoryEntry{row.Entry()}, index.History)
	pending, err := s.HistoryReservations(ctx, f.InstanceID, []string{"key"})
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, row.ReservationData, pending[0].ReservationData)
	_, err = s.(*store).engine.query("DELETE type::record('sv_history',$args[0])", []string{key}, false)
	require.NoError(t, err)
	_, err = s.ReadSnapshotIndex(ctx, f.InstanceID)
	require.ErrorContains(t, err, "incomplete history index")
	_, err = s.ReplayPage(ctx, b.ReplayPoint{InstanceID: f.InstanceID, Revision: b.CurrentRevision}, b.HistoryCursor{})
	require.ErrorContains(t, err, "incomplete history index")
}

func TestUpgradeAcrossHeaderPages(t *testing.T) {
	ctx := t.Context()
	open := New(t.TempDir())
	s, err := open(ctx)
	require.NoError(t, err)
	const id = "pages"
	require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: id, WorkflowName: "job", Status: b.StatusRunning}))
	err = s.(*store).run(ctx, func(tx *transaction) error {
		d := tx.edit(id)
		d.LastID = 130
		tx.put("sv_counter", "index_schema", 2, fields{})
		tx.put("sv_signal", "1", &b.Signal{InstanceID: id, ID: 1, Channel: "old", DeliveredSeq: 2, ConsumedSeq: 3, ConsumedKey: "3", Payload: []byte("true")}, fields{"iid": id, "eid": 1})
		tx.put("sv_signal", "2", &b.Signal{InstanceID: id, ID: 2, Channel: "old", DeliveredSeq: 2, Payload: []byte("42")}, fields{"iid": id, "eid": 2})
		for i := int64(1); i <= d.LastID; i++ {
			row := &b.HistoryEvent{InstanceID: id, ID: i, Seq: i, ActivityID: fmt.Sprint(i), Command: "sleep", EventType: b.HistoryReserved, DataType: "json", CreatedAt: tx.now}
			key := pair(id, row.ActivityID)
			tx.put("sv_history", key, struct{}{}, fields{"iid": id, "seq": i})
			tx.put("sv_value", key, row, fields{"iid": id, "eid": i})
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, s.Close())
	s, err = open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	index, err := s.ReadSnapshotIndex(ctx, id)
	require.NoError(t, err)
	require.Len(t, index.History, 130)
	for i := range index.History {
		require.Equal(t, "json", index.History[i].DataType)
	}

	head, err := s.OpenReplay(ctx, id)
	require.NoError(t, err)
	require.Equal(t, int64(130), head.Commands)
	require.Equal(t, head.Commands, head.Events)
	p := b.ReplayPoint{InstanceID: id, Revision: head.Revision}
	var cursor b.HistoryCursor
	for cursor.After < head.Commands {
		page, err := s.ReplayPage(ctx, p, cursor)
		require.NoError(t, err)
		require.Len(t, page, min(b.ReplayPageSize, int(head.Commands-cursor.After)))
		for i := range page {
			cursor.After++
			require.Equal(t, cursor.After, page[i].Seq)
		}
	}
	positions, err := s.ReplaySignals(ctx, p, 0)
	require.NoError(t, err)
	require.Equal(t, []b.SignalPosition{{ID: 1, Channel: "old", DeliveredSeq: 2, ConsumedSeq: 3}, {ID: 2, Channel: "old", DeliveredSeq: 2}}, positions)
	v, err := s.NextSignal(ctx, id, "old")
	require.NoError(t, err)
	require.Equal(t, "42", string(v.Payload))
	stats, err := s.ReplaySignalStats(ctx, p, "old", 3)
	require.NoError(t, err)
	require.Equal(t, b.SignalStats{Count: 1, FirstID: 2}, stats)
}

// Tagging a delivery must not even decode a stored value. Deliberately
// unreadable bodies detect accidental reads and rewrites in either path.
func TestDeliverAllUsesOnlyHeaders(t *testing.T) {
	ctx := t.Context()
	s, err := New(t.TempDir())(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	const id = "header-delivery"
	require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: id, WorkflowName: "job", Status: b.StatusRunning}))
	f, ok, err := s.AcquireLease(ctx, id, "work", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	_, err = s.ReserveHistory(ctx, &f, id, "timer", "sleep", 1)
	require.NoError(t, err)
	_, err = s.SetHistoryValueIfNull(ctx, &f, id, "timer", "sleep", b.HistoryTimerExpired, []byte("true"))
	require.NoError(t, err)
	signal, err := s.AppendSignal(ctx, id, "ch", []byte("123"))
	require.NoError(t, err)
	_, err = s.(*store).engine.query(`UPDATE type::record('sv_value',$args[0]) SET payload='invalid';
 UPDATE type::record('sv_signal_value',$args[1]) SET payload='invalid';`, []string{pair(id, "timer"), fmt.Sprint(signal)}, false)
	require.NoError(t, err)
	result, err := s.CommitObservation(ctx, &f, &b.ObservationCommit{Seq: 2, DeliverAll: true, Record: &b.HistoryEvent{InstanceID: id, Seq: 2, ActivityID: "wait", Command: "await", DataType: "json", EventType: b.HistoryAwaitCompleted, EventData: []byte("{}")}})
	require.NoError(t, err)
	require.Contains(t, result.Delivered.HistoryKeys, "timer")
	require.Contains(t, result.Delivered.Signals, b.SignalRef{ID: signal, Channel: "ch"})
	_, err = s.GetHistoryEvent(ctx, id, "timer")
	require.Error(t, err)
	_, err = s.NextSignal(ctx, id, "ch")
	require.Error(t, err)
}

func TestSplitVersionThreeInbox(t *testing.T) {
	ctx := t.Context()
	open := New(t.TempDir())
	s, err := open(ctx)
	require.NoError(t, err)
	const id = "split"
	require.NoError(t, s.CreateInstance(ctx, &b.WorkflowInstance{InstanceID: id, WorkflowName: "job", Status: b.StatusRunning}))
	err = s.(*store).run(ctx, func(tx *transaction) error {
		tx.put("sv_counter", "index_schema", 3, fields{})
		for i := int64(1); i <= 2; i++ {
			v := &b.Signal{ID: i, Channel: fmt.Sprint(i), InstanceID: id, Payload: []byte("42"), DeliveredSeq: 1}
			if i == 2 {
				tx.put("sv_signal_value", "2", v.Payload, fields{})
				v.Payload = nil
			}
			tx.indexSignal(v, b.SignalPosition{ID: i, Channel: v.Channel, DeliveredSeq: 1}, 8)
			tx.put("sv_signal", fmt.Sprint(i), v, fields{"iid": id, "revision": 3})
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, s.Close())
	s, err = open(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	for _, ch := range []string{"1", "2"} {
		v, err := s.NextSignal(ctx, id, ch)
		require.NoError(t, err)
		require.NotNil(t, v)
		require.Equal(t, "42", string(v.Payload))
	}
	positions, err := s.ReplaySignals(ctx, b.ReplayPoint{InstanceID: id, Revision: 7}, 0)
	require.NoError(t, err)
	require.Empty(t, positions)
	positions, err = s.ReplaySignals(ctx, b.ReplayPoint{InstanceID: id, Revision: 8}, 0)
	require.NoError(t, err)
	require.Len(t, positions, 2)
}
