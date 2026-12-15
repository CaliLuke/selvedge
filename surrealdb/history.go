package surrealdb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	b "github.com/CaliLuke/selvedge/backend"
)

func (d *document) history(key string) *b.HistoryEvent {
	if d == nil {
		return nil
	}
	if h, ok := d.historyRows[key]; ok {
		return h
	}
	h := d.tx.value(d.Instance.InstanceID, key)
	d.historyRows[key] = h
	return h
}

func (d *document) record(now time.Time, e b.HistoryEvent) (*b.HistoryEvent, error) {
	if e.InstanceID != d.Instance.InstanceID || e.Seq <= 0 && !strings.HasPrefix(e.ActivityID, "$") {
		return nil, b.ErrHistoryKeyConflict
	}
	if h := d.history(e.ActivityID); h != nil {
		if h.Command != e.Command || h.Seq != e.Seq {
			return nil, b.ErrHistoryKeyConflict
		}
		return h, nil
	}
	if e.Seq != 0 {
		for _, h := range d.historyRows {
			if h != nil && h.Seq == e.Seq {
				return nil, b.ErrHistoryKeyConflict
			}
		}
		if len(d.tx.query("SELECT VALUE payload FROM sv_history WHERE iid=$args[0] AND seq=$args[1] LIMIT 1", e.InstanceID, e.Seq)) > 0 {
			return nil, b.ErrHistoryKeyConflict
		}
	}
	d.LastID++
	if e.Seq > 0 {
		d.Commands++
	}
	e.ID = d.LastID
	e.CreatedAt = now
	e.DeliveredSeq = 0
	if e.EventData != nil {
		e.DeliveredSeq = e.Seq
	}
	d.historyRows[e.ActivityID] = &e
	return &e, nil
}

func (d *document) reserve(now time.Time, key, cmd string, seq int64, data []byte) (*b.HistoryEvent, error) {
	return d.record(now, b.HistoryEvent{InstanceID: d.Instance.InstanceID, ActivityID: key, Command: cmd, Seq: seq, EventType: b.HistoryReserved, DataType: "json", ReservationData: data})
}

func (d *document) fill(key, cmd string, kind b.HistoryEventType, data []byte, delivered int64) (*b.HistoryEvent, error) {
	h := d.history(key)
	if h == nil || h.Command != cmd || delivered != 0 && h.Seq > delivered {
		return nil, b.ErrHistoryKeyConflict
	}
	if h.EventData == nil {
		h.EventType = kind
		h.EventData = data
		h.DeliveredSeq = delivered
		h.DataType = "json"
	}
	return h, nil
}

func (s *store) ReserveHistory(ctx context.Context, f *b.Fence, id, key, cmd string, seq int64) (*b.HistoryEvent, error) {
	return s.RecordHistory(ctx, f, &b.HistoryEvent{InstanceID: id, ActivityID: key, Command: cmd, Seq: seq, EventType: b.HistoryReserved, DataType: "json"})
}

func (s *store) RecordHistory(ctx context.Context, f *b.Fence, e *b.HistoryEvent) (out *b.HistoryEvent, err error) {
	err = s.guarded(ctx, f, e.InstanceID, func(t *transaction, d *document) error {
		var e2 error
		out, e2 = d.record(t.now, *e)
		return e2
	})
	return
}

func (s *store) SetHistoryValueIfNull(ctx context.Context, f *b.Fence, id, key, cmd string, kind b.HistoryEventType, data []byte) (out *b.HistoryEvent, err error) {
	write := func(_ *transaction, d *document) error {
		if d == nil {
			return b.ErrHistoryKeyConflict
		}
		if d.Instance.Status == b.StatusRunning {
			d.Instance.Runnable = true
		}
		var e error
		out, e = d.fill(key, cmd, kind, data, 0)
		return e
	}
	if f == nil && kind == b.HistoryTimerExpired {
		err = s.run(ctx, func(t *transaction) error { return write(t, t.edit(id)) })
	} else {
		err = s.guarded(ctx, f, id, write)
	}
	return
}

func (s *store) GetHistoryEvent(ctx context.Context, id, key string) (*b.HistoryEvent, error) {
	return read(ctx, s, func(t *transaction) *b.HistoryEvent { return t.value(id, key) })
}

func (s *store) HistoryIndex(ctx context.Context, id string) ([]b.HistoryEntry, error) {
	return read(ctx, s, func(t *transaction) []b.HistoryEntry {
		return selectRows[b.HistoryEntry](t, "SELECT VALUE payload FROM (SELECT payload,seq FROM sv_history WHERE iid=$args[0] AND seq>0 ORDER BY seq)", id)
	})
}

func (s *store) HistoryBatch(ctx context.Context, id string, keys []string) ([]*b.HistoryEvent, error) {
	return s.historyRows(ctx, id, keys, "sv_value")
}

func (s *store) HistoryReservations(ctx context.Context, id string, keys []string) ([]*b.HistoryEvent, error) {
	return s.historyRows(ctx, id, keys, "sv_reservation")
}

func (s *store) historyRows(ctx context.Context, id string, keys []string, table string) ([]*b.HistoryEvent, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	ids := make([]string, len(keys))
	for i, key := range keys {
		ids[i] = pair(id, key)
	}
	return read(ctx, s, func(t *transaction) []*b.HistoryEvent {
		rows := selectRows[*b.HistoryEvent](t, "SELECT VALUE payload FROM $args[0].map(|$k| type::record('"+table+"',$k))", ids)
		if table == "sv_value" {
			t.restoreDelivery(rows)
		}
		return rows
	})
}

func (s *store) GetHistoryCount(ctx context.Context, id string) (int64, error) {
	return read(ctx, s, func(t *transaction) int64 {
		if d := t.get(id); d != nil {
			return d.LastID
		}
		return 0
	})
}

func (s *store) GetHistoryPaginated(ctx context.Context, id string, after int64, n int) ([]*b.HistoryEvent, bool, error) {
	n = limit(n)
	rows, err := read(ctx, s, func(t *transaction) []*b.HistoryEvent {
		rows := selectRows[*b.HistoryEvent](t, "SELECT VALUE payload FROM (SELECT payload,eid FROM sv_value WHERE iid=$args[0] AND eid>$args[1] ORDER BY eid LIMIT $args[2])", id, after, n+1)
		t.restoreDelivery(rows)
		return rows
	})
	return rows[:min(n, len(rows))], len(rows) > n, err
}

// The store mutex covers just the metadata reads. Batches can run after
// another handle has committed without changing the captured positions.
func (s *store) ReadSnapshotIndex(ctx context.Context, id string) (*b.SnapshotIndex, error) {
	return read(ctx, s, func(t *transaction) *b.SnapshotIndex {
		d := t.get(id)
		if d == nil {
			return nil
		}
		entries := selectRows[b.HistoryEntry](t, "SELECT VALUE payload FROM sv_history WHERE iid=$args[0]", id)
		if t.err != nil {
			return nil
		}
		if int64(len(entries)) != d.LastID {
			t.err = fmt.Errorf("incomplete history index for %q: got %d entries, expected %d", id, len(entries), d.LastID)
			return nil
		}
		seen := make([]bool, len(entries))
		for i := range entries {
			eid := entries[i].ID
			if eid < 1 || eid > d.LastID || seen[eid-1] {
				t.err = fmt.Errorf("invalid history ID %d for %q", eid, id)
				return nil
			}
			seen[eid-1] = true
		}
		return &b.SnapshotIndex{Instance: new(d.Instance), CancelRequested: d.Cancel, History: entries, Signals: t.positions(id)}
	})
}

func (s *store) ReadSnapshot(ctx context.Context, id string) (*b.InstanceSnapshot, error) {
	return read(ctx, s, func(t *transaction) *b.InstanceSnapshot {
		d := t.get(id)
		if d == nil {
			return nil
		}
		rows := selectRows[*b.HistoryEvent](t, "SELECT VALUE payload FROM (SELECT payload,eid FROM sv_value WHERE iid=$args[0] ORDER BY eid)", id)
		t.restoreDelivery(rows)
		return &b.InstanceSnapshot{Instance: new(d.Instance), CancelRequested: d.Cancel, History: rows, Signals: t.positions(id)}
	})
}

func (s *store) ReserveTimer(ctx context.Context, f *b.Fence, seq int64, timer *b.TimerSubscription) (out *b.HistoryEvent, err error) {
	err = s.guarded(ctx, f, timer.InstanceID, func(t *transaction, d *document) error {
		data, e := json.Marshal(b.SleepReservation{ExpiresAt: timer.ExpiresAt})
		if e != nil {
			return e
		}
		out, e = d.reserve(t.now, timer.TimerID, "sleep", seq, data)
		if e != nil || out.EventData != nil || lookup[b.TimerSubscription](t, "sv_timer", pair(timer.InstanceID, timer.TimerID)) != nil {
			return e
		}
		var r b.SleepReservation
		if e := json.Unmarshal(out.ReservationData, &r); e != nil {
			return e
		}
		v := *timer
		v.ID = t.next()
		v.ExpiresAt = r.ExpiresAt
		v.CreatedAt = t.now
		t.putTimer(&v)
		return nil
	})
	return
}

func (s *store) FireTimer(ctx context.Context, timer *b.TimerSubscription) error {
	return s.run(ctx, func(t *transaction) error {
		d := t.edit(timer.InstanceID)
		if d == nil {
			return nil
		}
		h := d.history(timer.TimerID)
		if h == nil || h.Command != "sleep" {
			return b.ErrHistoryKeyConflict
		}
		v := lookup[b.TimerSubscription](t, "sv_timer", pair(timer.InstanceID, timer.TimerID))
		if v == nil {
			return nil
		}
		t.remove("sv_timer", pair(v.InstanceID, v.TimerID))
		if d.Instance.Status != b.StatusRunning {
			return nil
		}
		data, e := json.Marshal(map[string]any{"timer_id": v.TimerID, "expires_at": v.ExpiresAt.Format(time.RFC3339Nano), "completed": true})
		if e != nil {
			return e
		}
		d.Instance.Runnable = true
		_, e = d.fill(v.TimerID, "sleep", b.HistoryTimerExpired, data, 0)
		return e
	})
}

func (s *store) FindExpiredTimers(ctx context.Context, n int) ([]*b.TimerSubscription, error) {
	return read(ctx, s, func(t *transaction) []*b.TimerSubscription {
		return selectRows[*b.TimerSubscription](t, "SELECT VALUE payload FROM (SELECT payload,due,eid FROM sv_timer WHERE due<=$args[0] ORDER BY due,eid LIMIT $args[1])", t.now.UnixNano(), limit(n))
	})
}

func (s *store) RemoveTimerSubscription(ctx context.Context, id, key string) error {
	return s.guarded(ctx, b.ContextFence(ctx, id), id, func(_ *transaction, d *document) error { d.tx.remove("sv_timer", pair(id, key)); return nil })
}

func (t *transaction) value(id, key string) *b.HistoryEvent {
	row := lookup[b.HistoryEvent](t, "sv_value", pair(id, key))
	if row != nil {
		t.restoreDelivery([]*b.HistoryEvent{row})
	}
	return row
}

// Late delivery is stored only in the header. A value written with an
// initial position never changes. Pending rows have no delivery.
func (t *transaction) restoreDelivery(rows []*b.HistoryEvent) {
	for start := 0; start < len(rows) && t.err == nil; start += b.ReplayPageSize {
		var ids []string
		var pending map[string]*b.HistoryEvent
		for _, h := range rows[start:min(start+b.ReplayPageSize, len(rows))] {
			if h == nil || h.Seq == 0 || h.DeliveredSeq > 0 || h.EventData == nil {
				continue
			}
			if pending == nil {
				pending = make(map[string]*b.HistoryEvent)
			}
			ids = append(ids, pair(h.InstanceID, h.ActivityID))
			pending[h.ActivityID] = h
		}
		if len(ids) == 0 {
			continue
		}
		headers := selectRows[b.HistoryEntry](t, "SELECT VALUE payload FROM $args[0].map(|$k| type::record('sv_history',$k))", ids)
		for i := range headers {
			h := &headers[i]
			if row := pending[h.ActivityID]; row != nil && row.ID == h.ID {
				row.DeliveredSeq = h.DeliveredSeq
				delete(pending, h.ActivityID)
			}
		}
		if t.err == nil && len(pending) > 0 {
			t.err = fmt.Errorf("missing delivery header for %d events", len(pending))
		}
	}
}
