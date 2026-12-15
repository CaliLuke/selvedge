package backendtest

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	b "github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/internal/replay"
)

func (m *measuredHistory) ReplayPage(ctx context.Context, p b.ReplayPoint, c b.HistoryCursor) ([]b.HistoryEntry, error) {
	m.pages++
	page, err := m.Store.ReplayPage(ctx, p, c)
	if len(page) > b.ReplayPageSize {
		return nil, fmt.Errorf("unbounded page of %d entries", len(page))
	}
	return page, err
}

// Mutations happen before the second header page is even requested.
// Selecting by max ID alone would expose both the fill and the delivery.
func snapshotPages(t *testing.T, s b.Store) {
	ctx := t.Context()
	const id = "snapshot-revisions"
	f := create(t, s, id)
	for n := int64(b.ReplayPageSize + 2); n > 0; n-- {
		_, err := s.ReserveHistory(ctx, &f, id, fmt.Sprint(n), "sleep", n)
		require.NoError(t, err)
	}
	for _, k := range []string{"$z", "$a", "$ab"} {
		_, err := s.RecordHistory(ctx, &f, &b.HistoryEvent{InstanceID: id, ActivityID: k, EventType: b.HistoryWorkflowFailed, EventData: []byte("null"), DataType: "json"})
		require.NoError(t, err)
	}
	m := &measuredHistory{Store: s}
	snap, err := replay.OpenSnapshot(ctx, m, id)
	require.NoError(t, err)
	require.Zero(t, m.pages)
	p := b.ReplayPoint{InstanceID: id, Revision: snap.Revision}
	page, err := s.ReplayPage(ctx, p, b.HistoryCursor{Order: b.Insertion})
	require.NoError(t, err)
	require.Len(t, page, b.ReplayPageSize)
	require.Equal(t, "34", page[0].ActivityID)
	seen := 0
	err = snap.Walk(ctx, func(h *b.HistoryEvent) error {
		seen++
		if seen <= 3 {
			require.Equal(t, []string{"$a", "$ab", "$z"}[seen-1], h.ActivityID)
			return nil
		}
		require.Equal(t, int64(seen-3), h.Seq)
		require.False(t, h.Entry().HasData)
		if h.Seq == 1 {
			require.Equal(t, 2, m.pages)
			_, err := s.SetHistoryValueIfNull(ctx, &f, id, "34", "sleep", b.HistoryTimerExpired, []byte("true"))
			require.NoError(t, err)
			_, err = s.ReserveHistory(ctx, &f, id, "later", "sleep", 40)
			require.NoError(t, err)
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 37, seen)
	require.Equal(t, 3, m.pages)
	entry, err := s.ReplayKey(ctx, p, "34")
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.False(t, entry.HasData)
	missing, err := s.ReplayKey(ctx, p, "later")
	require.NoError(t, err)
	require.Nil(t, missing)
	require.NoError(t, s.ReleaseLease(ctx, f, false))
}

func signalPages(t *testing.T, s b.Store) {
	ctx := t.Context()
	const id = "signal-revisions"
	f := create(t, s, id)
	_, err := s.ReserveHistory(ctx, &f, id, "timer", "sleep", 1)
	require.NoError(t, err)
	_, err = s.SetHistoryValueIfNull(ctx, &f, id, "timer", "sleep", b.HistoryTimerExpired, []byte("true"))
	require.NoError(t, err)
	ids := make([]int64, 0, b.ReplayPageSize+1)
	for range b.ReplayPageSize + 1 {
		v, err := s.AppendSignal(ctx, id, "ch", []byte("1"))
		require.NoError(t, err)
		ids = append(ids, v)
	}
	point := func() b.ReplayPoint {
		h, err := s.OpenReplay(ctx, id)
		require.NoError(t, err)
		return b.ReplayPoint{InstanceID: id, Revision: h.Revision}
	}
	before := point()
	_, err = s.CommitObservation(ctx, &f, &b.ObservationCommit{Seq: 2, DeliverAll: true, Record: &b.HistoryEvent{InstanceID: id, Seq: 2, ActivityID: "wait", Command: "await", DataType: "json", EventType: b.HistoryAwaitCompleted, EventData: []byte("{}")}})
	require.NoError(t, err)
	mid := point()
	first, err := s.ReplaySignals(ctx, mid, 0)
	require.NoError(t, err)
	require.Len(t, first, b.ReplayPageSize)
	last := ids[len(ids)-1]
	_, err = s.CommitObservation(ctx, &f, &b.ObservationCommit{Seq: 3, Record: &b.HistoryEvent{InstanceID: id, Seq: 3, ActivityID: "receive", Command: "receive:ch", DataType: "json", EventType: b.HistorySignalReceived}, Consume: &b.SignalConsume{Channel: "ch", ID: last}})
	require.NoError(t, err)
	after := point()
	for _, tc := range []struct {
		point               b.ReplayPoint
		count               int
		delivered, consumed int64
	}{{before, 0, 0, 0}, {mid, len(ids), 2, 0}, {after, len(ids) - 1, 2, 3}} {
		entry, err := s.ReplayKey(ctx, tc.point, "timer")
		require.NoError(t, err)
		require.Equal(t, tc.delivered, entry.DeliveredSeq)
		stats, err := s.ReplaySignalStats(ctx, tc.point, "ch", 3)
		require.NoError(t, err)
		require.Equal(t, tc.count, stats.Count)
		page, err := s.ReplaySignals(ctx, tc.point, first[len(first)-1].ID)
		require.NoError(t, err)
		if tc.count == 0 {
			require.Empty(t, page)
			continue
		}
		require.Equal(t, ids[0], stats.FirstID)
		require.Equal(t, []b.SignalPosition{{ID: last, Channel: "ch", DeliveredSeq: 2, ConsumedSeq: tc.consumed}}, page)
	}
	require.NoError(t, s.ReleaseLease(ctx, f, false))
}
