package selvedge

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/CaliLuke/selvedge/backend"
)

// recordedSource gives caller-owned histories the same batch semantics as
// stored histories. Only the current batch is copied into workflow memory.
type recordedSource struct {
	history        *RecordedHistory
	keys           map[string]int
	order, signals []int
	commands       int
}

func (r recordedSource) HistoryBatch(ctx context.Context, id string, keys []string) ([]*backend.HistoryEvent, error) {
	rows := make([]*backend.HistoryEvent, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		i, ok := r.keys[key]
		if !ok || id != r.history.Instance.InstanceID {
			return nil, errors.New("unknown recorded event")
		}
		row := r.history.Events[i].event(id, int64(i+1))
		row.EventData = slices.Clone(row.EventData)
		row.EventDataBinary = slices.Clone(row.EventDataBinary)
		row.ReservationData = slices.Clone(row.ReservationData)
		rows = append(rows, &row)
	}
	return rows, nil
}

// The portable source is immutable and a pending entry contains no result.
func (r recordedSource) HistoryReservations(ctx context.Context, id string, keys []string) ([]*backend.HistoryEvent, error) {
	return r.HistoryBatch(ctx, id, keys)
}

func (r *RecordedEvent) event(id string, eventID int64) backend.HistoryEvent {
	return backend.HistoryEvent{ID: eventID, InstanceID: id, ActivityID: r.Key, Seq: r.Seq, Command: r.Command, EventType: backend.HistoryEventType(r.EventType), EventData: r.Data, EventDataBinary: r.Binary, DataType: r.DataType, ReservationData: r.Reservation, DeliveredSeq: r.DeliveredSeq}
}

// Validate caller-owned recordings once, preserving arbitrary input order
// without duplicating all event headers or signal positions.
func indexRecording(h *RecordedHistory) (*recordedSource, error) {
	if h == nil || h.Format != historyFormat {
		return nil, ErrUnsupportedHistoryFormat
	}
	if err := validateRecordedInstance(h.Instance); err != nil {
		return nil, err
	}
	r := &recordedSource{history: h, keys: make(map[string]int, len(h.Events)), order: make([]int, len(h.Events)), signals: make([]int, len(h.Signals))}
	for i := range h.Events {
		e := &h.Events[i]
		if _, duplicate := r.keys[e.Key]; duplicate {
			return nil, fmt.Errorf("duplicate recorded history key %q", e.Key)
		}
		if e.Seq < 0 {
			return nil, fmt.Errorf("invalid history index at sequence %d", e.Seq)
		}
		if e.Seq > 0 {
			r.commands++
		}
		r.keys[e.Key] = i
		r.order[i] = i
	}
	slices.SortFunc(r.order, func(a, b int) int {
		x, y := &h.Events[a], &h.Events[b]
		return cmp.Or(cmp.Compare(x.Seq, y.Seq), cmp.Compare(x.Key, y.Key))
	})
	for i, k := range r.order {
		if n := h.Events[k].Seq; i > 0 && n > 0 && n == h.Events[r.order[i-1]].Seq {
			return nil, fmt.Errorf("duplicate recorded command position %d", n)
		}
	}
	for i := range r.signals {
		r.signals[i] = i
	}
	slices.SortFunc(r.signals, func(a, b int) int { return cmp.Compare(h.Signals[a].ID, h.Signals[b].ID) })
	for i, k := range r.signals {
		if id := h.Signals[k].ID; i > 0 && id == h.Signals[r.signals[i-1]].ID {
			return nil, fmt.Errorf("duplicate recorded signal ID %d", id)
		}
	}
	return r, nil
}

func (r *recordedSource) OpenReplay(context.Context, string) (*backend.ReplayHead, error) {
	inst := r.history.Instance
	return &backend.ReplayHead{Instance: &backend.WorkflowInstance{InstanceID: inst.InstanceID, WorkflowName: inst.WorkflowName, Status: inst.Status, InputData: inst.Input, OutputData: inst.Output, CancelReason: inst.CancelReason, ParentInstanceID: inst.ParentInstanceID, ParentKey: inst.ParentKey}, CancelRequested: inst.CancelRequested, Events: int64(len(r.order)), Commands: int64(r.commands)}, nil
}
func (r *recordedSource) entry(i int) backend.HistoryEntry {
	row := r.history.Events[i].event(r.history.Instance.InstanceID, int64(i+1))
	return row.Entry()
}
func (r *recordedSource) ReplayKey(_ context.Context, _ backend.ReplayPoint, key string) (*backend.HistoryEntry, error) {
	i, ok := r.keys[key]
	if !ok {
		return nil, nil
	}
	e := r.entry(i)
	return &e, nil
}
func (r *recordedSource) ReplayPage(_ context.Context, _ backend.ReplayPoint, c backend.HistoryCursor) ([]backend.HistoryEntry, error) {
	indices := r.order
	boundary := len(indices) - r.commands
	var start int
	switch c.Order {
	case backend.Commands:
		start = sort.Search(len(indices), func(i int) bool { return r.history.Events[indices[i]].Seq > c.After })
	case backend.Lifecycle:
		indices = indices[:boundary]
		start = sort.Search(len(indices), func(i int) bool { return r.history.Events[indices[i]].Key > c.Key })
	case backend.Insertion:
		start = int(min(max(c.After, 0), int64(len(indices))))
	}
	page := make([]backend.HistoryEntry, min(len(indices)-start, backend.ReplayPageSize))
	for i := range page {
		j := start + i
		if c.Order != backend.Insertion {
			j = indices[j]
		}
		page[i] = r.entry(j)
	}
	return page, nil
}
func (r *recordedSource) ReplaySignals(_ context.Context, _ backend.ReplayPoint, after int64) ([]backend.SignalPosition, error) {
	start := sort.Search(len(r.signals), func(i int) bool { return r.history.Signals[r.signals[i]].ID > after })
	page := make([]backend.SignalPosition, min(len(r.signals)-start, backend.ReplayPageSize))
	for i := range page {
		page[i] = backend.SignalPosition(r.history.Signals[r.signals[start+i]])
	}
	return page, nil
}
func (r *recordedSource) ReplaySignalStats(_ context.Context, _ backend.ReplayPoint, channel string, seq int64) (backend.SignalStats, error) {
	var out backend.SignalStats
	for _, i := range r.signals {
		p := r.history.Signals[i]
		if p.Channel == channel && p.DeliveredSeq > 0 && p.DeliveredSeq <= seq && (p.ConsumedSeq == 0 || p.ConsumedSeq > seq) {
			if out.Count == 0 {
				out.FirstID = p.ID
			}
			out.Count++
		}
	}
	return out, nil
}
