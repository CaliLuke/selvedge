package surrealdb

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"unsafe"

	b "github.com/CaliLuke/selvedge/backend"
)

// Record IDs are unambiguous even when workflow IDs and keys contain
// arbitrary punctuation. All parameters, including IDs, are bound values.
func encode(v string) string { return "x" + base64.RawURLEncoding.EncodeToString([]byte(v)) }

func pair(id, key string) string { return encode(id) + "." + encode(key) }

type fields map[string]any
type mutation struct {
	Table  string `json:"tbl"`
	ID     string `json:"rid"`
	Remove bool   `json:"remove"`
	Fields fields `json:"fields"`
}

func (t *transaction) put(table, id string, value any, f fields) {
	payload, err := json.Marshal(value)
	if err != nil {
		t.err = err
		return
	}
	f["payload"] = string(payload)
	t.ops = append(t.ops, mutation{Table: table, ID: id, Fields: f})
}

func (t *transaction) remove(table, id string) {
	t.ops = append(t.ops, mutation{Table: table, ID: id, Remove: true})
}

// The byte slice borrows a Rust string for this iteration only. Decoders
// must copy any data they retain. Neither string conversion nor encoding/json
// keeps a reference to the input buffer.
func fetchRows[T any](t *transaction, sql string, args []any, decode func([]byte, *T) error) []T {
	if t.err != nil {
		return nil
	}
	rows, err := t.engine.query(sql, args, true)
	if err != nil {
		t.err = err
		return nil
	}
	defer rows.close()
	out := make([]T, rows.size())
	for i := range out {
		ptr, n := rows.at(i)
		if err := decode(unsafe.Slice(ptr, n), &out[i]); err != nil {
			t.err = err
			return nil
		}
	}
	return out
}

// The first read error aborts the operation, including any staged writes.
func (t *transaction) query(sql string, args ...any) []string {
	return fetchRows(t, sql, args, func(row []byte, out *string) error { *out = string(row); return nil })
}

func selectRows[T any](t *transaction, sql string, args ...any) []T {
	return fetchRows(t, sql, args, func(row []byte, out *T) error { return json.Unmarshal(row, out) })
}

func lookup[T any](t *transaction, table, id string) *T {
	rows := selectRows[T](t, "SELECT VALUE payload FROM type::record('"+table+"',$args[0])", id)
	if len(rows) == 0 {
		return nil
	}
	return &rows[0]
}

func (d *document) flush() {
	t, i := d.tx, &d.Instance
	var ready *int64
	if i.LeaseExpiresMS != nil {
		ready = i.LeaseExpiresMS
	} else if i.Runnable {
		ready = new(int64)
	}
	summary, err := json.Marshal(b.WorkflowInstance{InstanceID: i.InstanceID, WorkflowName: i.WorkflowName, Status: i.Status, StartedAt: i.StartedAt, UpdatedAt: i.UpdatedAt, CancelReason: i.CancelReason})
	if err != nil {
		t.err = err
		return
	}
	d.Revision++
	t.put("sv_instance", encode(i.InstanceID), d, fields{"summary": string(summary), "iid": i.InstanceID, "workflow": i.WorkflowName, "state": i.Status, "started": i.StartedAt.UnixNano(), "parent_id": i.ParentInstanceID, "ready": ready})
	for _, h := range d.historyRows {
		if h != nil {
			t.putHistory(h, d.Revision)
		}
	}
	for key, header := range d.tags {
		header.Delivered = d.Revision
		t.saveHeader(i.InstanceID, pair(i.InstanceID, key), header)
	}
	for _, v := range d.tasks {
		if v != nil {
			t.putTask(v)
		}
	}
	for _, v := range d.signals {
		if v != nil {
			t.putSignal(v, d.Revision)
		}
	}
}

func (t *transaction) putHistory(h *b.HistoryEvent, rev int64) {
	key := pair(h.InstanceID, h.ActivityID)
	t.putHeader(key, h, rev)
	t.put("sv_value", key, h, fields{"iid": h.InstanceID, "eid": h.ID})
}

// A reservation remains independently readable if the child or timer
// completes after a reader has captured its pending state.
func (t *transaction) putHeader(key string, h *b.HistoryEvent, rev int64) {
	stamped := versionedHeader{HistoryEntry: h.Entry(), Issued: rev}
	if rev > 0 {
		if prev := lookup[versionedHeader](t, "sv_history", key); prev != nil {
			stamped.Issued, stamped.Filled, stamped.Delivered, stamped.Pending = prev.Issued, prev.Filled, prev.Delivered, prev.Pending
			if !prev.HasData && !prev.HasBinary && (stamped.HasData || stamped.HasBinary) {
				stamped.Filled = rev
				stamped.Pending = &prev.HistoryEntry
			}
			if prev.DeliveredSeq == 0 && h.DeliveredSeq > 0 {
				stamped.Delivered = rev
			}
		}
	}
	if stamped.Issued == rev {
		t.orderHeader(h.InstanceID, &stamped, key)
	}
	t.saveHeader(h.InstanceID, key, &stamped)
	if len(h.ReservationData) > 0 {
		r := *h
		r.EventData = nil
		r.EventDataBinary = nil
		t.put("sv_reservation", key, &r, fields{})
	}
}

func (t *transaction) saveHeader(id, key string, h *versionedHeader) {
	t.put("sv_history", key, h, fields{"iid": id, "seq": h.Seq, "delivered": h.DeliveredSeq, "filled": h.HasData, "revision": 3})
}

// Signal payloads are immutable. Only append and migration store the bytes.
// Delivery batches rewrite positions without reading the inbox bodies.
func (t *transaction) insertSignal(v *b.Signal) {
	t.put("sv_signal_value", strconv.FormatInt(v.ID, 10), v.Payload, fields{})
	header := *v
	header.Payload = nil
	t.putSignal(&header, 0)
}

func (t *transaction) signalPayload(id int64) []byte {
	data := lookup[[]byte](t, "sv_signal_value", strconv.FormatInt(id, 10))
	if data == nil {
		if t.err == nil {
			t.err = fmt.Errorf("missing signal value %d", id)
		}
		return nil
	}
	return *data
}

func (t *transaction) putSignal(v *b.Signal, rev int64) {
	pos := b.SignalPosition{ID: v.ID, Channel: v.Channel, DeliveredSeq: v.DeliveredSeq, ConsumedSeq: v.ConsumedSeq}
	t.indexSignal(v, pos, rev)
	header, err := json.Marshal(pos)
	if err != nil {
		t.err = err
		return
	}
	t.put("sv_signal", strconv.FormatInt(v.ID, 10), v, fields{"revision": 4, "iid": v.InstanceID, "eid": v.ID, "channel": v.Channel, "delivered": v.DeliveredSeq, "consumed": v.ConsumedKey != "", "position": string(header)})
}

func (t *transaction) putTask(v *b.ActivityTask) {
	expiry := v.ScheduleDeadlineMS
	due := v.NotBeforeMS
	if v.Status == "running" {
		due = *v.ClaimExpiresMS + 1
		switch {
		case v.MaxAttempts > 0 && v.Failures+1 >= v.MaxAttempts:
			expiry = v.ClaimExpiresMS
		case v.ScheduleToStartMS > 0:
			expiry = new(*v.ClaimExpiresMS + v.ScheduleToStartMS)
		default:
			expiry = nil
		}
	}
	t.put("sv_task", pair(v.InstanceID, v.ActivityID), v, fields{"iid": v.InstanceID, "eid": v.ID, "seq": v.Seq, "state": v.Status, "due": due, "expiry": expiry, "job": v.ActivityName, "lane": v.Queue})
}

func (t *transaction) putTimer(v *b.TimerSubscription) {
	t.put("sv_timer", pair(v.InstanceID, v.TimerID), v, fields{"iid": v.InstanceID, "eid": v.ID, "due": v.ExpiresAt.UnixNano()})
}

func (t *transaction) putLock(l b.SystemLock) {
	t.put("sv_lock", encode(l.LockName), l, fields{"expiry": l.ExpiresAt.UnixNano()})
}
