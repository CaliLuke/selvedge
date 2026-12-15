package replay

import (
	"context"
	"fmt"

	"github.com/CaliLuke/selvedge/backend"
)

const (
	historyBatchSize  = 32
	historyBatchBytes = 256 << 10
)

// HistoryWindow reads an ordered index once, on demand. The window owns
// only unconsumed rows. An oversized value is fetched alone and passed on
// immediately. Workflow code may of course retain its own results.
type HistoryWindow struct {
	remaining []backend.HistoryEntry
	rows      map[string]*backend.HistoryEvent
}

func NewHistoryWindow(index []backend.HistoryEntry) *HistoryWindow {
	return &HistoryWindow{remaining: index, rows: make(map[string]*backend.HistoryEvent)}
}

func (w *HistoryWindow) Next(ctx context.Context, store backend.HistoryBatchReader, id string) (*backend.HistoryEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(w.remaining) == 0 {
		return nil, nil
	}
	h := w.remaining[0]
	// Empty reservations and SignalNone are fully described by the index.
	// A late completion can be arbitrarily large, so do not read it.
	if !h.HasData && !h.HasBinary && h.PayloadBytes == 0 {
		w.remaining = w.remaining[1:]
		return &backend.HistoryEvent{
			ID: h.ID, InstanceID: id, Seq: h.Seq, DeliveredSeq: h.DeliveredSeq,
			ActivityID: h.ActivityID, Command: h.Command, EventType: h.EventType, DataType: h.DataType, CreatedAt: h.CreatedAt,
		}, nil
	}
	if len(w.rows) == 0 {
		if err := w.fetch(ctx, store, id); err != nil {
			return nil, err
		}
	}
	row := w.rows[h.ActivityID]
	if row == nil || row.InstanceID != id || row.ID != h.ID || row.Seq != h.Seq || row.Command != h.Command {
		return nil, fmt.Errorf("missing or changed history row at sequence %d", h.Seq)
	}
	// A concurrent completion or delivery is visible only on the next attempt.
	if !h.HasData {
		row.EventData = nil
		row.EventType = h.EventType
		row.DataType = h.DataType
	}
	if !h.HasBinary {
		row.EventDataBinary = nil
	}
	row.DeliveredSeq = h.DeliveredSeq
	if row.Entry() != h {
		return nil, fmt.Errorf("changed history payload at sequence %d", h.Seq)
	}
	delete(w.rows, h.ActivityID)
	w.remaining = w.remaining[1:]
	return row, nil
}

func (w *HistoryWindow) fetch(ctx context.Context, store backend.HistoryBatchReader, id string) error {
	keys := make([]string, 0, historyBatchSize)
	var size int64
	pending := !w.remaining[0].HasData && !w.remaining[0].HasBinary
	for i := range w.remaining {
		h := &w.remaining[i]
		if (!h.HasData && !h.HasBinary) != pending || pending && h.PayloadBytes == 0 {
			break
		}
		if len(keys) == historyBatchSize || len(keys) > 0 && h.PayloadBytes > historyBatchBytes-size {
			break
		}
		keys = append(keys, h.ActivityID)
		size += h.PayloadBytes
	}
	load := store.HistoryBatch
	if pending {
		load = store.HistoryReservations
	}
	rows, err := load(ctx, id, keys)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row != nil {
			w.rows[row.ActivityID] = row
		}
	}
	if len(w.rows) != len(keys) {
		return fmt.Errorf("expected %d history rows, got %d", len(keys), len(w.rows))
	}
	return nil
}
