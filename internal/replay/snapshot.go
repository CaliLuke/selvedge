package replay

import (
	"context"

	"github.com/CaliLuke/selvedge/backend"
)

// Snapshot owns a revision and a reader, with no open transaction.
type Snapshot struct {
	*backend.ReplayHead
	reader backend.ReplayReader
	source backend.HistoryBatchReader
}

func (s *Snapshot) walk(ctx context.Context, entries []backend.HistoryEntry, visit func(*backend.HistoryEvent) error) error {
	w := NewHistoryWindow(entries)
	for range entries {
		row, err := w.Next(ctx, s.source, s.Instance.InstanceID)
		if err != nil {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *Snapshot) event(ctx context.Context, h *backend.HistoryEntry) (*backend.HistoryEvent, error) {
	if h == nil {
		return nil, nil
	}
	return NewHistoryWindow([]backend.HistoryEntry{*h}).Next(ctx, s.source, s.Instance.InstanceID)
}

// Failure reads only the lifecycle row used to check a terminal outcome.
func (s *Snapshot) Failure(ctx context.Context) (*backend.HistoryEvent, error) {
	return s.lookup(ctx, "$workflow_failed")
}
