package selvedge

import (
	"io/fs"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/internal/migrations"
)

func TestReplayRevisionUpgrade(t *testing.T) { testReplayRevisionUpgrade(t, sqliteSchemaBackend) }

// Upgrade populated databases. Existing rows are visible at revision zero,
// and the first subsequent update must preserve their original state.
func testReplayRevisionUpgrade(t *testing.T, factory schemaBackendFactory) {
	b := factory(t)
	ctx := t.Context()
	path := b.dialect + "/20251217000000_initial_schema.sql"
	initial, err := fs.ReadFile(EmbeddedMigrationsFS(), path)
	require.NoError(t, err)
	_, err = migrations.ApplyMigrations(ctx, b.db, b.dialect, fstest.MapFS{path: &fstest.MapFile{Data: initial}})
	require.NoError(t, err)
	const id = "upgrade"
	s := b.store
	require.NoError(t, s.CreateInstance(ctx, &backend.WorkflowInstance{InstanceID: id, WorkflowName: "test", InputData: []byte("null"), Status: StatusRunning, StartedAt: time.Now()}))
	f, ok, err := s.AcquireLease(ctx, id, "seed", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	pending, err := s.ReserveHistory(ctx, &f, id, "timer", "sleep", 1)
	require.NoError(t, err)
	_, err = s.RecordHistory(ctx, &f, &backend.HistoryEvent{InstanceID: id, ActivityID: "$start", DataType: "json", EventType: backend.HistoryNowRecorded, EventData: []byte("null")})
	require.NoError(t, err)
	signal, err := s.AppendSignal(ctx, id, "old", []byte("1"))
	require.NoError(t, err)
	_, err = s.CommitObservation(ctx, &f, &backend.ObservationCommit{Seq: 2, DeliverAll: true, Record: &backend.HistoryEvent{InstanceID: id, ActivityID: "wait", Command: "await", EventType: backend.HistoryAwaitCompleted, DataType: "json", EventData: []byte("{}"), Seq: 2}})
	require.NoError(t, err)
	versions, err := migrations.ApplyMigrations(ctx, b.db, b.dialect, EmbeddedMigrationsFS())
	require.NoError(t, err)
	require.Equal(t, []string{"20261214000000"}, versions)
	head, err := s.OpenReplay(ctx, id)
	require.NoError(t, err)
	require.Equal(t, int64(3), head.Events)
	require.Equal(t, int64(2), head.Commands)
	require.Zero(t, head.Revision)
	_, err = s.SetHistoryValueIfNull(ctx, &f, id, "timer", "sleep", backend.HistoryTimerExpired, []byte("true"))
	require.NoError(t, err)
	_, err = s.CommitObservation(ctx, &f, &backend.ObservationCommit{Seq: 3, Record: &backend.HistoryEvent{InstanceID: id, ActivityID: "recv", Command: "receive:old", Seq: 3, EventType: backend.HistorySignalReceived, DataType: "json"}, Consume: &backend.SignalConsume{ID: signal, Channel: "old"}})
	require.NoError(t, err)
	p := backend.ReplayPoint{InstanceID: id, Revision: head.Revision}
	headers, err := s.ReplayPage(ctx, p, backend.HistoryCursor{})
	require.NoError(t, err)
	require.Len(t, headers, 2)
	require.Equal(t, pending.Entry(), headers[0])
	stats, err := s.ReplaySignalStats(ctx, p, "old", 3)
	require.NoError(t, err)
	require.Equal(t, backend.SignalStats{Count: 1, FirstID: signal}, stats)
}
