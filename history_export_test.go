package selvedge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/CaliLuke/selvedge/backend"
)

type streamWriteFunc func([]byte) (int, error)

func (f streamWriteFunc) Write(p []byte) (int, error) { return f(p) }

func TestSnapshotStreaming(t *testing.T) { testSnapshotStreaming(t, createTestApp) }

func testSnapshotStreaming(t *testing.T, factory replayAppFactory) {
	h, fs := s14Harness(t, factory)
	ctx := t.Context()
	const n = 65
	id := s14Seed(t, h, func(c *WorkflowContext, _ string) (string, error) {
		count := 0
		if err := SetQueryHandler(c, "count", func() (int, error) { return count, nil }); err != nil {
			return "", err
		}
		for range n {
			if _, err := Now(c); err != nil {
				return "", err
			}
			count++
		}
		return "ok", nil
	})
	f, ok, err := fs.AcquireLease(ctx, id, "seed", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	for i := n; i > 0; i-- {
		_, err := fs.RecordHistory(ctx, &f, &backend.HistoryEvent{InstanceID: id, ActivityID: fmt.Sprintf("#%d", i), Seq: int64(i), Command: "now", EventType: backend.HistoryNowRecorded, DataType: "json", EventData: []byte(`"2026-10-12T00:00:00Z"`)})
		require.NoError(t, err)
	}
	require.NoError(t, fs.CloseInstance(ctx, f, StatusCompleted, []byte(`"ok"`), nil))
	// A transaction attached to the caller's context must not determine
	// which late batch reads are visible inside the snapshot.
	stale, err := fs.Storage.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, fs.Storage.RollbackTransaction(stale))
	require.NoError(t, ReplayInstance(stale, h.app, id))
	pages, batches := 0, 0
	fs.Before = func(_ context.Context, method string) error {
		switch method {
		case "OpenReplay", "ReplaySignals":
			return nil
		case "ReplayPage":
			pages++
			return nil
		case "HistoryBatch":
			batches++
			return nil
		default:
			return fmt.Errorf("unexpected %s in read-only execution", method)
		}
	}
	_, err = Describe(ctx, h.app, id)
	require.NoError(t, err)
	require.Zero(t, pages)
	require.Zero(t, batches)
	count, err := Query[int](ctx, h.app, id, "count")
	require.NoError(t, err)
	require.Equal(t, n, count)
	require.Equal(t, 3, batches)
	require.Equal(t, 3, pages)
	pages, batches = 0, 0
	require.NoError(t, ReplayInstance(ctx, h.app, id))
	require.Equal(t, 3, batches)
	require.Equal(t, 3, pages)
	pages, batches = 0, 0
	var buf bytes.Buffer
	seenFirst := false
	err = ExportHistoryTo(ctx, h.app, id, streamWriteFunc(func(p []byte) (int, error) {
		if !seenFirst && bytes.Contains(p, []byte(`"key":"#1"`)) {
			seenFirst = true
			require.Equal(t, 1, pages)
			require.Equal(t, 1, batches, "first event must be written before fetching the next batch")
		}
		return buf.Write(p)
	}))
	require.NoError(t, err)
	require.True(t, seenFirst)
	require.Equal(t, 3, batches)
	exported, err := ExportHistory(ctx, h.app, id)
	require.NoError(t, err)
	encoded, err := json.Marshal(exported)
	require.NoError(t, err)
	require.Equal(t, encoded, buf.Bytes())
	parsed, err := ParseHistory(buf.Bytes())
	require.NoError(t, err)
	require.NoError(t, ReplayHistory(ctx, h.app, parsed))

	sentinel := errors.New("broken stream")
	pages, batches = 0, 0
	err = ExportHistoryTo(ctx, h.app, id, streamWriteFunc(func(p []byte) (int, error) {
		if batches > 0 {
			return 0, sentinel
		}
		return len(p), nil
	}))
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, 1, pages)
	require.Equal(t, 1, batches)
	pages, batches = 0, 0
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	err = ExportHistoryTo(cancelled, h.app, id, streamWriteFunc(func(p []byte) (int, error) { cancel(); return len(p), nil }))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, batches)
	err = ExportHistoryTo(ctx, h.app, id, streamWriteFunc(func([]byte) (int, error) { return 0, nil }))
	require.ErrorIs(t, err, io.ErrShortWrite)
	require.Zero(t, batches)
	fs.Before = func(_ context.Context, method string) error {
		if method == "ReplaySignals" {
			return sentinel
		}
		return nil
	}
	require.ErrorIs(t, ExportHistoryTo(ctx, h.app, id, io.Discard), sentinel)
	for _, failure := range []string{"OpenReplay", "ReplayPage", "HistoryBatch"} {
		fs.Before = func(_ context.Context, method string) error {
			if method == failure {
				return sentinel
			}
			return nil
		}
		_, err = Query[int](ctx, h.app, id, "count")
		require.ErrorIs(t, err, sentinel)
		err = ReplayInstance(ctx, h.app, id)
		require.ErrorIs(t, err, sentinel)
		var divergence *ReplayError
		require.False(t, errors.As(err, &divergence))
		require.ErrorIs(t, ExportHistoryTo(ctx, h.app, id, io.Discard), sentinel)
	}
}

func TestPendingSnapshotDiagnostics(t *testing.T) {
	h, fs := s14Harness(t, createTestApp)
	ctx := t.Context()
	id := s14Seed(t, h, func(c *WorkflowContext, _ string) (string, error) {
		if err := SetQueryHandler(c, "pending", func() (bool, error) {
			row, err := c.Storage().GetHistoryEvent(c.Context(), c.InstanceID(), "#1")
			if err != nil {
				return false, err
			}
			page, more, err := c.execCtx.Storage().GetHistoryPaginated(c.Context(), c.InstanceID(), 0, 1)
			return row != nil && row.EventData == nil && len(row.ReservationData) > 0 && len(page) == 1 && !more && page[0].EventData == nil, err
		}); err != nil {
			return "", err
		}
		return "", Sleep(c, time.Hour)
	})
	require.NoError(t, h.RunOnce(id))
	sentinel := errors.New("reservation unavailable")
	fs.Before = func(_ context.Context, m string) error {
		if m == "ReplayKey" {
			return sentinel
		}
		return nil
	}
	_, err := Query[bool](ctx, h.app, id, "pending")
	require.ErrorIs(t, err, sentinel)
	fs.Before = func(_ context.Context, m string) error {
		if m == "HistoryReservations" {
			return sentinel
		}
		return nil
	}
	err = ReplayInstance(ctx, h.app, id)
	require.ErrorIs(t, err, sentinel)
	var divergence *ReplayError
	require.False(t, errors.As(err, &divergence))
	fs.Before = nil
	count := 0
	fs.After = func(ctx context.Context, m string) error {
		switch m {
		case "OpenReplay":
			_, err := fs.Storage.SetHistoryValueIfNull(ctx, nil, id, "#1", "sleep", backend.HistoryTimerExpired, []byte("true"))
			return err
		case "HistoryReservations":
			count++
		case "HistoryBatch":
			return errors.New("unexpected result read")
		}
		return nil
	}
	pending, err := Query[bool](ctx, h.app, id, "pending")
	require.NoError(t, err)
	require.True(t, pending)
	require.Equal(t, 3, count, "one command plus two explicit diagnostic reads")
}

func TestReceiveAsyncReadFailureCannotRecordEmpty(t *testing.T) {
	h, fs := s14Harness(t, createTestApp)
	ctx := t.Context()
	id := s14Seed(t, h, func(c *WorkflowContext, _ string) (string, error) {
		if err := Await(c, func() bool { return Pending(c, "ch") > 0 }); err != nil {
			return "", err
		}
		v, _, err := ReceiveAsync[string](c, "ch")
		return v, err
	})
	require.NoError(t, h.app.Signal(ctx, id, "ch", "value"))
	sentinel := errors.New("signal stats unavailable")
	committed := false
	fs.After = func(_ context.Context, m string) error {
		if m == "CommitObservation" {
			committed = true
		}
		return nil
	}
	fs.Before = func(_ context.Context, m string) error {
		if committed && m == "ReplaySignalStats" {
			return sentinel
		}
		return nil
	}
	require.ErrorIs(t, h.RunOnce(id), sentinel)
	fs.After = nil
	fs.Before = nil
	row, err := fs.GetHistoryEvent(ctx, id, "#2")
	require.NoError(t, err)
	require.Nil(t, row)
	require.NoError(t, h.RunOnce(id))
	row, err = fs.GetHistoryEvent(ctx, id, "#2")
	require.NoError(t, err)
	require.Equal(t, backend.HistorySignalReceived, row.EventType)
	require.JSONEq(t, `"value"`, string(row.EventData))
}
