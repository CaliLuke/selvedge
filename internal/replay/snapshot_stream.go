package replay

import (
	"context"
	"fmt"

	"github.com/CaliLuke/selvedge/backend"
)

type Source interface {
	backend.ReplayReader
	backend.HistoryBatchReader
}

// OpenSnapshot captures only the instance and counters. No database handle,
// page, or transaction is held between the open and the first command.
func OpenSnapshot(ctx context.Context, store Source, id string) (*Snapshot, error) {
	head, err := store.OpenReplay(ctx, id)
	if err != nil || head == nil {
		return nil, err
	}
	if head.Instance == nil || head.Instance.InstanceID != id || head.Commands < 0 || head.Events < head.Commands || head.Revision < 0 {
		return nil, fmt.Errorf("invalid replay head for %q", id)
	}
	return &Snapshot{ReplayHead: head, reader: store, source: store}, nil
}

func (s *Snapshot) point() backend.ReplayPoint {
	return backend.ReplayPoint{InstanceID: s.Instance.InstanceID, Revision: s.Revision}
}

type historyStream struct {
	s      *Snapshot
	cursor backend.HistoryCursor
	left   int64
	window *HistoryWindow
}

func (s *Snapshot) stream(order backend.HistoryOrder) *historyStream {
	n := s.Commands
	if order == backend.Lifecycle {
		n = s.Events - s.Commands
	}
	return &historyStream{s: s, cursor: backend.HistoryCursor{Order: order}, left: n}
}

// Peek validates the entire next bounded page before exposing any values.
// Count and order checks catch truncated indexes without scanning ahead.
func (it *historyStream) peek(ctx context.Context) (*backend.HistoryEntry, error) {
	if it.window != nil && len(it.window.remaining) > 0 {
		return &it.window.remaining[0], nil
	}
	if it.left == 0 {
		return nil, nil
	}
	page, err := it.s.reader.ReplayPage(ctx, it.s.point(), it.cursor)
	if err != nil {
		return nil, err
	}
	if int64(len(page)) != min(it.left, backend.ReplayPageSize) {
		return nil, fmt.Errorf("incomplete history index: %d rows with %d remaining", len(page), it.left)
	}
	for i := range page {
		h := &page[i]
		if h.PayloadBytes < 0 || h.ID <= 0 || h.ActivityID == "" {
			return nil, fmt.Errorf("invalid history entry at %d", h.Seq)
		}
		if it.cursor.Order == backend.Commands {
			if h.Seq <= it.cursor.After {
				return nil, fmt.Errorf("invalid command position %d", h.Seq)
			}
			it.cursor.After = h.Seq
		} else {
			if h.Seq != 0 || h.ActivityID <= it.cursor.Key {
				return nil, fmt.Errorf("invalid lifecycle entry %q", h.ActivityID)
			}
			it.cursor.Key = h.ActivityID
		}
	}
	it.left -= int64(len(page))
	it.window = NewHistoryWindow(page)
	return &page[0], nil
}

func (it *historyStream) take(ctx context.Context) (*backend.HistoryEvent, error) {
	return it.window.Next(ctx, it.s.source, it.s.Instance.InstanceID)
}

// Walk visits lifecycle rows and commands in portable export order.
func (s *Snapshot) Walk(ctx context.Context, visit func(*backend.HistoryEvent) error) error {
	for _, order := range []backend.HistoryOrder{backend.Lifecycle, backend.Commands} {
		it := s.stream(order)
		for {
			h, err := it.peek(ctx)
			if err != nil {
				return err
			}
			if h == nil {
				break
			}
			row, err := it.take(ctx)
			if err != nil {
				return err
			}
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (s *Snapshot) WalkSignals(ctx context.Context, visit func(backend.SignalPosition) error) error {
	var after int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := s.reader.ReplaySignals(ctx, s.point(), after)
		if err != nil {
			return err
		}
		if len(page) > backend.ReplayPageSize {
			return fmt.Errorf("oversized signal page: %d", len(page))
		}
		for _, p := range page {
			if p.ID <= after {
				return fmt.Errorf("invalid signal position %d", p.ID)
			}
			after = p.ID
			if err := visit(p); err != nil {
				return err
			}
		}
		if len(page) < backend.ReplayPageSize {
			return ctx.Err()
		}
	}
}

func (s *Snapshot) lookup(ctx context.Context, key string) (*backend.HistoryEvent, error) {
	h, err := s.reader.ReplayKey(ctx, s.point(), key)
	if err != nil || h == nil {
		return nil, err
	}
	if h.ActivityID != key {
		return nil, fmt.Errorf("invalid recorded key %q", key)
	}
	return s.event(ctx, h)
}

func (s *Snapshot) diagnostic(ctx context.Context, after int64, limit int) ([]*backend.HistoryEvent, bool, error) {
	var out []*backend.HistoryEvent
	for {
		page, err := s.reader.ReplayPage(ctx, s.point(), backend.HistoryCursor{Order: backend.Insertion, After: after})
		if err != nil {
			return nil, false, err
		}
		if len(page) > backend.ReplayPageSize {
			return nil, false, fmt.Errorf("oversized diagnostic page: %d", len(page))
		}
		n := min(len(page), limit-len(out))
		for i := range n {
			h := &page[i]
			if h.ID <= after {
				return nil, false, fmt.Errorf("invalid history ID %d", h.ID)
			}
			after = h.ID
		}
		if err := s.walk(ctx, page[:n], func(row *backend.HistoryEvent) error { out = append(out, row); return nil }); err != nil {
			return nil, false, err
		}
		if n < len(page) {
			return out, true, nil
		}
		if n < backend.ReplayPageSize {
			return out, false, nil
		}
	}
}
