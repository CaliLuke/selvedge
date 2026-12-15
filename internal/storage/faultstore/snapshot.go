package faultstore

import (
	"context"

	"github.com/CaliLuke/selvedge/backend"
)

// ReadSnapshotIndex instruments explicit, materialized index requests.
func (s *Store) ReadSnapshotIndex(ctx context.Context, id string) (*backend.SnapshotIndex, error) {
	if err := s.before(ctx, "ReadSnapshotIndex"); err != nil {
		return nil, err
	}
	snapshot, err := s.Storage.ReadSnapshotIndex(ctx, id)
	return snapshot, s.after(ctx, "ReadSnapshotIndex", err)
}

func (s *Store) HistoryBatch(ctx context.Context, id string, keys []string) ([]*backend.HistoryEvent, error) {
	if err := s.before(ctx, "HistoryBatch"); err != nil {
		return nil, err
	}
	rows, err := s.Storage.HistoryBatch(ctx, id, keys)
	return rows, s.after(ctx, "HistoryBatch", err)
}

func (s *Store) HistoryReservations(ctx context.Context, id string, keys []string) ([]*backend.HistoryEvent, error) {
	if err := s.before(ctx, "HistoryReservations"); err != nil {
		return nil, err
	}
	rows, err := s.Storage.HistoryReservations(ctx, id, keys)
	return rows, s.after(ctx, "HistoryReservations", err)
}

func (s *Store) OpenReplay(ctx context.Context, id string) (*backend.ReplayHead, error) {
	if err := s.before(ctx, "OpenReplay"); err != nil {
		return nil, err
	}
	head, err := s.Storage.OpenReplay(ctx, id)
	return head, s.after(ctx, "OpenReplay", err)
}

func (s *Store) ReplayPage(ctx context.Context, p backend.ReplayPoint, c backend.HistoryCursor) ([]backend.HistoryEntry, error) {
	if err := s.before(ctx, "ReplayPage"); err != nil {
		return nil, err
	}
	page, err := s.Storage.ReplayPage(ctx, p, c)
	return page, s.after(ctx, "ReplayPage", err)
}

func (s *Store) ReplaySignalStats(ctx context.Context, p backend.ReplayPoint, ch string, seq int64) (backend.SignalStats, error) {
	if err := s.before(ctx, "ReplaySignalStats"); err != nil {
		return backend.SignalStats{}, err
	}
	result, err := s.Storage.ReplaySignalStats(ctx, p, ch, seq)
	return result, s.after(ctx, "ReplaySignalStats", err)
}

func (s *Store) ReplayKey(ctx context.Context, p backend.ReplayPoint, key string) (*backend.HistoryEntry, error) {
	if err := s.before(ctx, "ReplayKey"); err != nil {
		return nil, err
	}
	h, err := s.Storage.ReplayKey(ctx, p, key)
	return h, s.after(ctx, "ReplayKey", err)
}
func (s *Store) ReplaySignals(ctx context.Context, p backend.ReplayPoint, after int64) ([]backend.SignalPosition, error) {
	if err := s.before(ctx, "ReplaySignals"); err != nil {
		return nil, err
	}
	page, err := s.Storage.ReplaySignals(ctx, p, after)
	return page, s.after(ctx, "ReplaySignals", err)
}
