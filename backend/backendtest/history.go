package backendtest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	b "github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/internal/replay"
)

type measuredHistory struct {
	b.Store
	pages    int
	batches  int
	maxBytes int64
}

func (s *measuredHistory) HistoryBatch(ctx context.Context, id string, keys []string) ([]*b.HistoryEvent, error) {
	s.batches++
	rows, err := s.Store.HistoryBatch(ctx, id, keys)
	var size int64
	for _, row := range rows {
		size += row.Entry().PayloadBytes
	}
	s.maxBytes = max(size, s.maxBytes)
	return rows, err
}

func (s *measuredHistory) HistoryReservations(ctx context.Context, id string, keys []string) ([]*b.HistoryEvent, error) {
	s.batches++
	rows, err := s.Store.HistoryReservations(ctx, id, keys)
	for _, row := range rows {
		if row.EventData != nil || row.EventDataBinary != nil {
			return nil, fmt.Errorf("unexpected result in reservation %s", row.ActivityID)
		}
	}
	return rows, err
}

func seedHistory(t testing.TB, s b.Store, n int) b.Fence {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, s.CreateInstance(ctx, instance("large")))
	f, ok, err := s.AcquireLease(ctx, "large", "reader", 10*time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	value := []byte(`"` + strings.Repeat("é", 8191) + `"`)
	for i := n; i > 0; i-- {
		_, err := s.RecordHistory(ctx, &f, &b.HistoryEvent{InstanceID: f.InstanceID, ActivityID: fmt.Sprint(i), Seq: int64(i), Command: "step", EventType: b.HistoryActivityCompleted, EventData: value, DataType: "json"})
		require.NoError(t, err)
	}
	return f
}

func indexedHistory(t *testing.T, s b.Store) {
	ctx := t.Context()
	f := seedHistory(t, s, 65)
	_, err := s.ReserveHistory(ctx, &f, f.InstanceID, "pending", "sleep", 67)
	require.NoError(t, err)
	index, err := s.HistoryIndex(ctx, f.InstanceID)
	require.NoError(t, err)
	require.Len(t, index, 66)
	require.False(t, index[65].HasData)
	_, err = s.SetHistoryValueIfNull(ctx, &f, f.InstanceID, "pending", "sleep", b.HistoryTimerExpired, []byte("null"))
	require.NoError(t, err)
	empty, err := s.HistoryBatch(ctx, f.InstanceID, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
	other, err := s.HistoryBatch(ctx, "other", []string{"1"})
	require.NoError(t, err)
	require.Empty(t, other)
	m := &measuredHistory{Store: s}
	w := replay.NewHistoryWindow(index)
	for i := range index {
		row, err := w.Next(ctx, m, f.InstanceID)
		require.NoError(t, err)
		require.Equal(t, index[i], row.Entry())
		if i == 65 {
			require.Nil(t, row.EventData)
			require.Equal(t, b.HistoryReserved, row.EventType)
			continue
		}
		require.Equal(t, int64(i+1), row.Seq)
		require.Len(t, row.EventData, 16384)
		if i == 0 {
			require.Equal(t, 1, m.batches)
		}
	}
	require.Equal(t, 5, m.batches)
	require.Equal(t, int64(256<<10), m.maxBytes)
	require.NoError(t, s.ReleaseLease(ctx, f, false))
}

// BenchmarkHistory measures reading a prefix and a full 16 MiB history.
// Setup and writes are excluded. Allocations include each consumed header page.
func BenchmarkHistory(t *testing.B, open b.Open) {
	s, err := open(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	f := seedHistory(t, s, 1024)
	require.NoError(t, s.ReleaseLease(t.Context(), f, false))
	for _, n := range []int{1, 1024} {
		t.Run(fmt.Sprint(n), func(t *testing.B) {
			ctx := t.Context()
			m := &measuredHistory{Store: s}
			t.ReportAllocs()
			stop := fmt.Errorf("prefix consumed")
			for t.Loop() {
				snapshot, err := replay.OpenSnapshot(ctx, m, f.InstanceID)
				require.NoError(t, err)
				count := 0
				err = snapshot.Walk(ctx, func(*b.HistoryEvent) error {
					count++
					if count == n {
						return stop
					}
					return nil
				})
				require.ErrorIs(t, err, stop)
			}
			t.ReportMetric(float64(m.pages)/float64(t.N), "header-pages/op")
			t.ReportMetric(float64(m.batches)/float64(t.N), "batches/op")
			t.ReportMetric(float64(m.maxBytes), "max-batch-B")
		})
	}
}

// A writer may advance the workflow while a reader is between batches.
// A frozen reservation must stay pending and appended commands must stay out.
func streamSnapshot(t *testing.T, s b.Store) {
	ctx := t.Context()
	const id = "stream"
	missing, err := s.ReadSnapshotIndex(ctx, id)
	require.NoError(t, err)
	require.Nil(t, missing)
	f := create(t, s, id)
	first, err := s.RecordHistory(ctx, &f, &b.HistoryEvent{InstanceID: id, Seq: 1, ActivityID: "first", Command: "now", DataType: "json", EventType: b.HistoryNowRecorded, EventData: []byte("null")})
	require.NoError(t, err)
	pending, err := s.ReserveTimer(ctx, &f, 3, &b.TimerSubscription{InstanceID: id, ActivityID: "next", TimerID: "next", ExpiresAt: time.Now().Add(time.Hour)})
	require.NoError(t, err)
	m := &measuredHistory{Store: s}
	snapshot, err := replay.OpenSnapshot(ctx, m, id)
	require.NoError(t, err)
	var got []*b.HistoryEvent
	err = snapshot.Walk(ctx, func(row *b.HistoryEvent) error {
		got = append(got, row)
		if len(got) > 1 {
			return nil
		}
		require.Equal(t, 1, m.batches)
		_, err := s.SetHistoryValueIfNull(ctx, &f, id, "next", "sleep", b.HistoryTimerExpired, []byte(`"`+strings.Repeat("x", 1<<20)+`"`))
		require.NoError(t, err)
		_, err = s.ReserveHistory(ctx, &f, id, "later", "sleep", 4)
		require.NoError(t, err)
		_, err = s.RequestCancel(ctx, id, "late")
		return err
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, first.Entry(), got[0].Entry())
	require.Equal(t, pending.Entry(), got[1].Entry())
	require.Equal(t, pending.ReservationData, got[1].ReservationData)
	require.Nil(t, got[1].EventData)
	require.False(t, snapshot.CancelRequested)
	require.Equal(t, 2, m.batches)
	require.Equal(t, int64(4), m.maxBytes)
	fresh, err := s.ReadSnapshotIndex(ctx, id)
	require.NoError(t, err)
	require.True(t, fresh.CancelRequested)
	require.Len(t, fresh.History, 3)
	require.NoError(t, s.ReleaseLease(ctx, f, false))
}
